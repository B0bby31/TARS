// Package skillpack validates skills/packs.yaml manifests, checks SKILL.md
// frontmatter, and stages pinned local or upstream skill packs into a clean
// directory tree ready to package as a scratch OCI ImageVolume artifact.
package skillpack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/b0bby31/tars/pkg/contract"
)

var commitSHARE = regexp.MustCompile(`^[0-9a-f]{40}$`)

// Manifest mirrors skills/packs.yaml.
type Manifest struct {
	Version int    `yaml:"version"`
	Packs   []Pack `yaml:"packs"`
}

// Pack describes one OCI SkillPack image assembled from one or more sources.
type Pack struct {
	Name    string   `yaml:"name"`
	Image   string   `yaml:"image"`
	Sources []Source `yaml:"sources"`
}

// Source selects a local repository directory or a pinned upstream Git commit.
type Source struct {
	Local   string   `yaml:"local,omitempty"`
	Repo    string   `yaml:"repo,omitempty"`
	Ref     string   `yaml:"ref,omitempty"`
	License string   `yaml:"license,omitempty"`
	Paths   []string `yaml:"paths"`
}

type skillFrontmatter struct {
	Name        string `yaml:"name"`
	Description string `yaml:"description"`
}

// ParseManifest strictly parses a YAML skills/packs.yaml manifest.
func ParseManifest(raw []byte) (Manifest, error) {
	var m Manifest
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("parse manifest: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return Manifest{}, errors.New("parse manifest: unexpected multiple YAML documents")
	}
	return m, nil
}

// Validate checks manifest schema, commit-SHA pinning, paths, and local SKILL.md frontmatter.
func Validate(repoRoot string, m Manifest) error {
	if m.Version != 1 {
		return fmt.Errorf("unsupported version %d (want 1)", m.Version)
	}
	if len(m.Packs) == 0 {
		return errors.New("packs must contain at least one pack")
	}

	seenPacks := make(map[string]bool, len(m.Packs))
	for i, p := range m.Packs {
		if err := contract.ValidateSkillPackName(p.Name); err != nil {
			return fmt.Errorf("packs[%d]: %w", i, err)
		}
		if seenPacks[p.Name] {
			return fmt.Errorf("packs[%d]: duplicate pack name %q", i, p.Name)
		}
		seenPacks[p.Name] = true
		if strings.TrimSpace(p.Image) == "" {
			return fmt.Errorf("packs[%d] (%s): image must be set", i, p.Name)
		}
		if len(p.Sources) == 0 {
			return fmt.Errorf("packs[%d] (%s): sources must not be empty", i, p.Name)
		}
		seenPaths := make(map[string]bool)
		for j, s := range p.Sources {
			if err := validateSource(repoRoot, s, seenPaths); err != nil {
				return fmt.Errorf("packs[%d] (%s).sources[%d]: %w", i, p.Name, j, err)
			}
		}
	}
	return nil
}

func validateSource(repoRoot string, s Source, seenPaths map[string]bool) error {
	hasLocal := strings.TrimSpace(s.Local) != ""
	hasRepo := strings.TrimSpace(s.Repo) != ""
	switch {
	case hasLocal == hasRepo:
		return errors.New("must set exactly one of local or repo")
	case hasLocal:
		if err := contract.ValidateSourcePath(s.Local); err != nil {
			return fmt.Errorf("local: %w", err)
		}
	case hasRepo:
		if !strings.HasPrefix(s.Repo, "https://") {
			return fmt.Errorf("repo %q must use https://", s.Repo)
		}
		if !commitSHARE.MatchString(s.Ref) {
			return fmt.Errorf("ref %q must be a pinned 40-character lowercase git commit SHA", s.Ref)
		}
	}
	if s.License != "" {
		if err := contract.ValidateSourcePath(s.License); err != nil {
			return fmt.Errorf("license: %w", err)
		}
	}
	if len(s.Paths) == 0 {
		return errors.New("paths must not be empty")
	}
	for _, p := range s.Paths {
		if err := contract.ValidateSourcePath(p); err != nil {
			return fmt.Errorf("path %q: %w", p, err)
		}
		if seenPaths[p] {
			return fmt.Errorf("duplicate staged path %q across pack sources", p)
		}
		seenPaths[p] = true
	}

	if hasLocal {
		srcRoot := filepath.Join(repoRoot, filepath.FromSlash(s.Local))
		resolvedRoot, err := filepath.EvalSymlinks(srcRoot)
		if err != nil {
			return fmt.Errorf("local dir %q: %w", s.Local, err)
		}
		for _, p := range s.Paths {
			if err := validateTreeEntry(resolvedRoot, filepath.Join(srcRoot, filepath.FromSlash(p)), p); err != nil {
				return err
			}
		}
		if s.License != "" {
			licPath := filepath.Join(srcRoot, filepath.FromSlash(s.License))
			resolved, info, err := statContained(resolvedRoot, licPath)
			if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
				return fmt.Errorf("license %q must be a non-empty regular file (%v)", s.License, resolved)
			}
		}
	}
	return nil
}

func validateTreeEntry(resolvedRoot, candidate, relPath string) error {
	resolved, info, err := statContained(resolvedRoot, candidate)
	if err != nil {
		return fmt.Errorf("path %q: %w", relPath, err)
	}
	if !strings.HasPrefix(relPath, "skills/") {
		return nil
	}
	var skillMD string
	if info.IsDir() {
		skillMD = filepath.Join(resolved, "SKILL.md")
	} else if info.Mode().IsRegular() && filepath.Base(resolved) == "SKILL.md" {
		skillMD = resolved
	} else {
		return fmt.Errorf("skill path %q must be a directory containing SKILL.md", relPath)
	}
	mdResolved, mdInfo, err := statContained(resolvedRoot, skillMD)
	if err != nil || !mdInfo.Mode().IsRegular() {
		return fmt.Errorf("skill path %q missing SKILL.md", relPath)
	}
	raw, err := os.ReadFile(mdResolved)
	if err != nil {
		return fmt.Errorf("read %s: %w", relPath, err)
	}
	if err := ValidateSkillFrontmatter(raw); err != nil {
		return fmt.Errorf("skill %q SKILL.md: %w", relPath, err)
	}
	return nil
}

// ValidateSkillFrontmatter verifies that a SKILL.md starts with YAML
// frontmatter containing non-empty name and description fields.
func ValidateSkillFrontmatter(raw []byte) error {
	norm := strings.ReplaceAll(string(raw), "\r\n", "\n")
	if !strings.HasPrefix(norm, "---\n") {
		return errors.New("must begin with '---' YAML frontmatter")
	}
	rest := norm[len("---\n"):]
	end := strings.Index(rest, "\n---\n")
	if end < 0 {
		if strings.HasSuffix(rest, "\n---") {
			end = len(rest) - len("\n---")
		} else {
			return errors.New("missing closing '---' frontmatter delimiter")
		}
	}
	var fm skillFrontmatter
	if err := yaml.Unmarshal([]byte(rest[:end]), &fm); err != nil {
		return fmt.Errorf("invalid YAML frontmatter: %w", err)
	}
	if strings.TrimSpace(fm.Name) == "" {
		return errors.New("frontmatter name must be set")
	}
	if strings.TrimSpace(fm.Description) == "" {
		return errors.New("frontmatter description must be set")
	}
	return nil
}

// Stage copies all declared paths (and licenses) for packName into outDir,
// cloning pinned git commits when repo sources are used.
func Stage(ctx context.Context, repoRoot string, m Manifest, packName, outDir string) error {
	if err := Validate(repoRoot, m); err != nil {
		return err
	}
	var pack *Pack
	for i := range m.Packs {
		if m.Packs[i].Name == packName {
			pack = &m.Packs[i]
			break
		}
	}
	if pack == nil {
		return fmt.Errorf("pack %q not found in manifest", packName)
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return fmt.Errorf("create stage dir %s: %w", outDir, err)
	}

	tmpParent, err := os.MkdirTemp("", "tars-skillpack-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpParent)

	for i, src := range pack.Sources {
		var srcRoot string
		if src.Local != "" {
			srcRoot = filepath.Join(repoRoot, filepath.FromSlash(src.Local))
		} else {
			srcRoot = filepath.Join(tmpParent, fmt.Sprintf("src-%d", i))
			if err := clonePinned(ctx, src.Repo, src.Ref, srcRoot); err != nil {
				return fmt.Errorf("clone %s@%s: %w", src.Repo, src.Ref, err)
			}
		}

		resolvedRoot, err := filepath.EvalSymlinks(srcRoot)
		if err != nil {
			return err
		}
		for _, p := range src.Paths {
			if err := validateTreeEntry(resolvedRoot, filepath.Join(srcRoot, filepath.FromSlash(p)), p); err != nil {
				return err
			}
			if err := copyContained(resolvedRoot, filepath.Join(srcRoot, filepath.FromSlash(p)), filepath.Join(outDir, filepath.FromSlash(p))); err != nil {
				return err
			}
		}
		if src.License != "" {
			licSrc := filepath.Join(srcRoot, filepath.FromSlash(src.License))
			resolvedLic, info, err := statContained(resolvedRoot, licSrc)
			if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
				return fmt.Errorf("license %q must be a non-empty regular file", src.License)
			}
			licDst := filepath.Join(outDir, "LICENSES", fmt.Sprintf("%d-%s", i, filepath.Base(src.License)))
			if err := copyFile(resolvedLic, licDst); err != nil {
				return err
			}
		}
	}
	return nil
}

func clonePinned(ctx context.Context, repo, commitSHA, destDir string) error {
	runGit := func(args ...string) error {
		cmd := exec.CommandContext(ctx, "git", args...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("git %v: %w: %s", args, err, strings.TrimSpace(string(out)))
		}
		return nil
	}
	if err := runGit("init", destDir); err != nil {
		return err
	}
	if err := runGit("-C", destDir, "remote", "add", "origin", repo); err != nil {
		return err
	}
	if err := runGit("-C", destDir, "fetch", "--depth=1", "origin", commitSHA); err != nil {
		return err
	}
	return runGit("-C", destDir, "checkout", "--detach", commitSHA)
}

func copyContained(resolvedRoot, src, dst string) error {
	resolved, info, err := statContained(resolvedRoot, src)
	if err != nil {
		return err
	}
	if info.IsDir() {
		if err := os.MkdirAll(dst, 0o755); err != nil {
			return err
		}
		entries, err := os.ReadDir(resolved)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := copyContained(resolvedRoot, filepath.Join(resolved, entry.Name()), filepath.Join(dst, entry.Name())); err != nil {
				return err
			}
		}
		return nil
	}
	if info.Mode().IsRegular() {
		return copyFile(resolved, dst)
	}
	return fmt.Errorf("unsupported file type for %s", src)
}

func statContained(resolvedRoot, p string) (string, fs.FileInfo, error) {
	resolved, err := filepath.EvalSymlinks(p)
	if err != nil {
		return "", nil, err
	}
	rel, err := filepath.Rel(resolvedRoot, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", nil, fmt.Errorf("%q escapes source root", p)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", nil, err
	}
	return resolved, info, nil
}

func copyFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
