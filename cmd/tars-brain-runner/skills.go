package main

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/b0bby31/tars/pkg/contract"
)

const (
	maxSkillPackBytes int64 = 16 << 20 // 16 MiB total across seeded skills/rules
	maxPolicyBytes    int64 = 1 << 20  // 1 MiB
)

func loadSkillsManifest(taskCfgDir string) (*contract.SkillsManifest, error) {
	manifestPath := filepath.Join(taskCfgDir, contract.SkillsFile)
	raw, err := os.ReadFile(manifestPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", contract.SkillsFile, err)
	}
	var manifest contract.SkillsManifest
	if err := contract.DecodeObject(raw, &manifest, true); err != nil {
		return nil, fmt.Errorf("parse %s: %w", contract.SkillsFile, err)
	}
	if err := manifest.Validate(); err != nil {
		return nil, fmt.Errorf("validate %s: %w", contract.SkillsFile, err)
	}
	return &manifest, nil
}

// resolvePolicySource picks POLICY.md, legacy GEMINI.md, or (when omitted from
// /task-cfg) the file declared by skills.json policyFrom inside SkillPacksDir.
func resolvePolicySource(cfg seedConfig, manifest *contract.SkillsManifest) (string, string, error) {
	policyPath := filepath.Join(cfg.TaskCfgDir, contract.PolicyFile)
	if _, err := os.Stat(policyPath); err == nil {
		return policyPath, contract.PolicyFile, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", "", fmt.Errorf("stat %s: %w", policyPath, err)
	}

	legacyPath := filepath.Join(cfg.TaskCfgDir, "GEMINI.md")
	if _, err := os.Stat(legacyPath); err == nil {
		return legacyPath, "GEMINI.md", nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", "", fmt.Errorf("stat %s: %w", legacyPath, err)
	}

	if manifest != nil && manifest.PolicyFrom != nil {
		packRoot, resolved, info, err := resolveSkillPackFile(
			cfg.SkillPacksDir,
			manifest.PolicyFrom.SkillPack,
			manifest.PolicyFrom.SourcePath,
			flattenKey(manifest.PolicyFrom.SourcePath),
		)
		if err != nil {
			return "", "", fmt.Errorf("policyFrom %s/%s: %w", manifest.PolicyFrom.SkillPack, manifest.PolicyFrom.SourcePath, err)
		}
		_ = packRoot
		if info.Size() == 0 {
			return "", "", fmt.Errorf("policyFrom %s/%s is empty", manifest.PolicyFrom.SkillPack, manifest.PolicyFrom.SourcePath)
		}
		if info.Size() > maxPolicyBytes {
			return "", "", fmt.Errorf("policyFrom %s/%s exceeds %d bytes", manifest.PolicyFrom.SkillPack, manifest.PolicyFrom.SourcePath, maxPolicyBytes)
		}
		return resolved, manifest.PolicyFrom.SkillPack + "/" + manifest.PolicyFrom.SourcePath, nil
	}

	return "", "", fmt.Errorf("no %s, GEMINI.md, or policyFrom found", contract.PolicyFile)
}

func seedSkills(skillPacksDir, geminiConfigDir string, manifest *contract.SkillsManifest) error {
	if manifest == nil || len(manifest.Skills) == 0 {
		return nil
	}
	if skillPacksDir == "" {
		skillPacksDir = contract.SkillPacksDir
	}

	remaining := maxSkillPackBytes
	for _, entry := range manifest.Skills {
		target := entry.TargetName()
		if entry.IsRule() {
			_, resolved, info, err := resolveSkillPackFile(
				skillPacksDir,
				entry.SkillPack,
				entry.SourcePath,
				flattenKey(entry.SourcePath),
			)
			if err != nil {
				return fmt.Errorf("rule %s/%s: %w", entry.SkillPack, entry.SourcePath, err)
			}
			if info.Size() == 0 {
				return fmt.Errorf("rule %s/%s is empty", entry.SkillPack, entry.SourcePath)
			}
			if info.Size() > remaining {
				return fmt.Errorf("skill packs exceed max size (%d bytes)", maxSkillPackBytes)
			}
			remaining -= info.Size()
			dst := filepath.Join(geminiConfigDir, "rules", target)
			if err := copyFile(resolved, dst, 0o600); err != nil {
				return err
			}
			continue
		}

		dstSkillDir := filepath.Join(geminiConfigDir, "skills", target)
		if err := seedSingleSkill(skillPacksDir, entry, dstSkillDir, &remaining); err != nil {
			return fmt.Errorf("skill %s/%s: %w", entry.SkillPack, entry.SourcePath, err)
		}
	}
	return nil
}

func seedSingleSkill(skillPacksDir string, entry contract.MountedSkill, dstDir string, remaining *int64) error {
	packRoot, resolvedPackRoot, err := resolvePackRoot(skillPacksDir, entry.SkillPack)
	if err != nil {
		return err
	}

	literal := filepath.Join(packRoot, filepath.FromSlash(entry.SourcePath))
	if resolved, info, err := statContained(resolvedPackRoot, literal); err == nil {
		if info.IsDir() {
			if err := os.MkdirAll(dstDir, 0o700); err != nil {
				return err
			}
			visited := map[string]bool{resolved: true}
			if err := copySkillTree(resolvedPackRoot, resolved, resolved, dstDir, visited, remaining); err != nil {
				return err
			}
			skillMD := filepath.Join(dstDir, "SKILL.md")
			mdInfo, err := os.Stat(skillMD)
			if err != nil || !mdInfo.Mode().IsRegular() || mdInfo.Size() == 0 {
				return errors.New("skill directory must contain a non-empty SKILL.md")
			}
			return nil
		}
		if info.Mode().IsRegular() {
			if path.Base(entry.SourcePath) != "SKILL.md" {
				return fmt.Errorf("skill path %q is a regular file not named SKILL.md (use rules/ prefix for rule files)", entry.SourcePath)
			}
			return copySkillMarkdown(resolved, info, dstDir, remaining)
		}
		return fmt.Errorf("unsupported file type for %s", entry.SourcePath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	// ConfigMap SkillPacks flatten directory paths using "--" because ConfigMap
	// keys cannot contain "/".
	flat := flattenKey(entry.SourcePath)
	candidate := flat + "--SKILL.md"
	if path.Base(entry.SourcePath) == "SKILL.md" {
		candidate = flat
	}
	_, resolved, info, err := resolveSkillPackFile(
		skillPacksDir,
		entry.SkillPack,
		candidate,
	)
	if err != nil {
		return err
	}
	return copySkillMarkdown(resolved, info, dstDir, remaining)
}

func copySkillMarkdown(src string, info os.FileInfo, dstDir string, remaining *int64) error {
	if info.Size() == 0 {
		return errors.New("SKILL.md is empty")
	}
	if info.Size() > *remaining {
		return fmt.Errorf("skill packs exceed max size (%d bytes)", maxSkillPackBytes)
	}
	*remaining -= info.Size()
	return copyFile(src, filepath.Join(dstDir, "SKILL.md"), 0o600)
}

func copySkillTree(resolvedPackRoot, skillRoot, srcDir, dstDir string, visited map[string]bool, remaining *int64) error {
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return fmt.Errorf("read dir %s: %w", srcDir, err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "..") {
			continue
		}
		candidate := filepath.Join(srcDir, name)
		resolved, info, err := statContained(resolvedPackRoot, candidate)
		if err != nil {
			return err
		}
		if !isWithinRoot(skillRoot, resolved) {
			return fmt.Errorf("path %q resolves outside declared skill directory", candidate)
		}
		dstPath := filepath.Join(dstDir, name)
		if info.IsDir() {
			linfo, err := os.Lstat(candidate)
			if err != nil {
				return fmt.Errorf("lstat %s: %w", candidate, err)
			}
			if linfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("directory symlink %q is not allowed in skill directory", candidate)
			}
			if visited[resolved] {
				return fmt.Errorf("directory cycle detected at %q", candidate)
			}
			visited[resolved] = true
			if err := os.MkdirAll(dstPath, 0o700); err != nil {
				return fmt.Errorf("create dir %s: %w", dstPath, err)
			}
			if err := copySkillTree(resolvedPackRoot, skillRoot, resolved, dstPath, visited, remaining); err != nil {
				return err
			}
			continue
		}
		if info.Mode().IsRegular() {
			if info.Size() > *remaining {
				return fmt.Errorf("skill packs exceed max size (%d bytes)", maxSkillPackBytes)
			}
			*remaining -= info.Size()
			if err := copyFile(resolved, dstPath, 0o600); err != nil {
				return err
			}
			continue
		}
		return fmt.Errorf("unsupported file type for %s", candidate)
	}
	return nil
}

func resolveSkillPackFile(skillPacksDir, packName string, candidates ...string) (string, string, os.FileInfo, error) {
	packRoot, resolvedPackRoot, err := resolvePackRoot(skillPacksDir, packName)
	if err != nil {
		return "", "", nil, err
	}
	for _, cand := range candidates {
		if cand == "" {
			continue
		}
		p := filepath.Join(packRoot, filepath.FromSlash(cand))
		resolved, info, err := statContained(resolvedPackRoot, p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return "", "", nil, err
		}
		if !info.Mode().IsRegular() {
			return "", "", nil, fmt.Errorf("%s is not a regular file", cand)
		}
		return resolvedPackRoot, resolved, info, nil
	}
	return "", "", nil, fmt.Errorf("not found in %s", packRoot)
}

func resolvePackRoot(skillPacksDir, packName string) (string, string, error) {
	if err := contract.ValidateSkillPackName(packName); err != nil {
		return "", "", err
	}
	if skillPacksDir == "" {
		skillPacksDir = contract.SkillPacksDir
	}
	packRoot := filepath.Join(skillPacksDir, packName)
	resolvedPackRoot, err := filepath.EvalSymlinks(packRoot)
	if err != nil {
		return "", "", fmt.Errorf("open skill pack %q: %w", packName, err)
	}
	info, err := os.Stat(resolvedPackRoot)
	if err != nil {
		return "", "", fmt.Errorf("stat skill pack %q: %w", packName, err)
	}
	if !info.IsDir() {
		return "", "", fmt.Errorf("skill pack %q is not a directory", packName)
	}
	return packRoot, resolvedPackRoot, nil
}

func statContained(resolvedRoot, path string) (string, os.FileInfo, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", nil, err
	}
	if !isWithinRoot(resolvedRoot, resolved) {
		return "", nil, fmt.Errorf("path %q resolves outside skill pack root", path)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", nil, err
	}
	return resolved, info, nil
}

func flattenKey(sourcePath string) string {
	return strings.ReplaceAll(strings.Trim(sourcePath, "/"), "/", "--")
}
