package main

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/b0bby31/tars/pkg/contract"
)

const maxTarExtractBytes int64 = 64 << 20 // 64 MiB

type seedConfig struct {
	HomeDir       string
	OAuthSeedDir  string
	ProfileCfgDir string
	// AgyBin, when set, is asked for its version: one that does not
	// enforce deny rules under ACP is not seeded a home.
	AgyBin        string
	SkillPacksDir string
	SettingsFile  string
}

func seedHome(cfg seedConfig) error {
	if cfg.HomeDir == "" {
		return errors.New("home directory must not be empty")
	}

	if cfg.AgyBin != "" {
		out, err := exec.Command(cfg.AgyBin, "--version").Output()
		if err != nil {
			return fmt.Errorf("ask %s for its version: %w", cfg.AgyBin, err)
		}
		if err := checkAgyVersion(string(out)); err != nil {
			return err
		}
	}

	geminiDir := filepath.Join(cfg.HomeDir, ".gemini")
	geminiConfigDir := filepath.Join(geminiDir, "config")
	agyCliDir := filepath.Join(geminiDir, "antigravity-cli")

	for _, dir := range []string{geminiConfigDir, agyCliDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create directory %s: %w", dir, err)
		}
	}

	if err := seedOAuthState(cfg.OAuthSeedDir, cfg.HomeDir); err != nil {
		return fmt.Errorf("seed oauth state: %w", err)
	}

	// The OAuth bundle is a copy of somebody's home. Of what it may hold,
	// only the login is wanted: a session's MCP servers come in
	// session/new, and its policy from the profile.
	policyDst := filepath.Join(geminiDir, "GEMINI.md")
	for _, stale := range []string{filepath.Join(geminiConfigDir, "mcp_config.json"), policyDst} {
		if err := os.RemoveAll(stale); err != nil {
			return fmt.Errorf("remove %s: %w", stale, err)
		}
	}

	manifest, err := loadSkillsManifest(cfg.ProfileCfgDir)
	if err != nil {
		return err
	}

	policySrc, policyLabel, err := resolvePolicySource(cfg, manifest)
	if err != nil {
		return err
	}
	if policySrc != "" {
		if err := copyFile(policySrc, policyDst, 0o600); err != nil {
			return fmt.Errorf("copy policy %s: %w", policyLabel, err)
		}
	}

	if err := seedSkills(cfg.SkillPacksDir, geminiConfigDir, manifest); err != nil {
		return fmt.Errorf("seed skills: %w", err)
	}

	// Render agy settings from the image's base settings plus the
	// profile's harness-neutral capabilities.json.
	settings, err := buildAgySettings(cfg.SettingsFile, filepath.Join(cfg.ProfileCfgDir, contract.CapabilitiesFile))
	if err != nil {
		return fmt.Errorf("render agy settings: %w", err)
	}
	if err := os.WriteFile(seededSettingsPath(cfg.HomeDir), settings, 0o600); err != nil {
		return fmt.Errorf("write agy settings: %w", err)
	}

	// Make mcp schema cache directory read-only (0500) so agy falls back to eager
	// MCP tool loading without needing local read_file access to schema files.
	mcpCacheDir := filepath.Join(agyCliDir, "mcp")
	if err := os.RemoveAll(mcpCacheDir); err != nil {
		return fmt.Errorf("reset mcp cache dir %s: %w", mcpCacheDir, err)
	}
	if err := os.MkdirAll(mcpCacheDir, 0o700); err != nil {
		return fmt.Errorf("create mcp cache dir %s: %w", mcpCacheDir, err)
	}
	if err := os.Chmod(mcpCacheDir, 0o500); err != nil {
		return fmt.Errorf("chmod mcp cache dir %s: %w", mcpCacheDir, err)
	}

	return nil
}

// seededSettingsPath is where seed-home writes the agy settings rendered
// from the profile's capabilities.
func seededSettingsPath(homeDir string) string {
	return filepath.Join(homeDir, ".gemini", "antigravity-cli", "settings.json")
}

func seedOAuthState(oauthSeedDir, homeDir string) error {
	if oauthSeedDir == "" {
		return nil
	}
	info, err := os.Stat(oauthSeedDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("oauth seed path %s is not a directory", oauthSeedDir)
	}

	tarballPath := filepath.Join(oauthSeedDir, "oauth-seed.tar.gz")
	if _, err := os.Stat(tarballPath); err == nil {
		return extractTarGzSafely(tarballPath, homeDir, maxTarExtractBytes)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	return copySecretDir(oauthSeedDir, homeDir)
}

func extractTarGzSafely(tarPath, destDir string, maxBytes int64) error {
	cleanDest, err := filepath.Abs(destDir)
	if err != nil {
		return fmt.Errorf("resolve destination path: %w", err)
	}

	f, err := os.Open(tarPath)
	if err != nil {
		return fmt.Errorf("open archive %s: %w", tarPath, err)
	}
	defer f.Close()

	gzr, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("open gzip stream: %w", err)
	}
	defer gzr.Close()

	tr := tar.NewReader(gzr)
	var totalWritten int64

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read tar header: %w", err)
		}

		targetPath, isRoot, err := resolveArchivePath(cleanDest, hdr.Name)
		if err != nil {
			return err
		}
		if isRoot {
			continue
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			mode := fs.FileMode(hdr.Mode).Perm() | 0o700
			if err := os.MkdirAll(targetPath, mode); err != nil {
				return fmt.Errorf("create dir %s: %w", targetPath, err)
			}
			if err := os.Chmod(targetPath, mode); err != nil {
				return fmt.Errorf("chmod dir %s: %w", targetPath, err)
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
				return fmt.Errorf("create parent dir for %s: %w", targetPath, err)
			}
			remaining := maxBytes - totalWritten
			if remaining < 0 || hdr.Size > remaining {
				return fmt.Errorf("archive exceeds max extracted size (%d bytes)", maxBytes)
			}
			mode := fs.FileMode(hdr.Mode).Perm() | 0o600
			out, err := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return fmt.Errorf("create file %s: %w", targetPath, err)
			}
			n, copyErr := io.Copy(out, io.LimitReader(tr, remaining+1))
			closeErr := out.Close()
			if copyErr != nil {
				return fmt.Errorf("write file %s: %w", targetPath, copyErr)
			}
			if closeErr != nil {
				return fmt.Errorf("close file %s: %w", targetPath, closeErr)
			}
			totalWritten += n
			if totalWritten > maxBytes {
				return fmt.Errorf("archive exceeds max extracted size (%d bytes)", maxBytes)
			}
		case tar.TypeSymlink:
			if err := validateSymlinkTarget(cleanDest, targetPath, hdr.Linkname); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
				return fmt.Errorf("create parent dir for symlink %s: %w", targetPath, err)
			}
			_ = os.Remove(targetPath)
			if err := os.Symlink(hdr.Linkname, targetPath); err != nil {
				return fmt.Errorf("create symlink %s: %w", targetPath, err)
			}
		case tar.TypeXHeader, tar.TypeXGlobalHeader:
			// Ignore PAX extended metadata headers.
			continue
		default:
			return fmt.Errorf("unsupported tar entry type %q for %s", hdr.Typeflag, hdr.Name)
		}
	}

	return nil
}

func resolveArchivePath(destRoot, rawName string) (string, bool, error) {
	if rawName == "" {
		return "", false, errors.New("tar entry has empty path")
	}
	if strings.HasPrefix(rawName, "/") || strings.HasPrefix(rawName, "\\") {
		return "", false, fmt.Errorf("tar entry uses absolute path: %q", rawName)
	}
	cleaned := filepath.Clean(filepath.FromSlash(rawName))
	if cleaned == "." {
		return destRoot, true, nil
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", false, fmt.Errorf("tar entry escapes destination: %q", rawName)
	}
	target := filepath.Join(destRoot, cleaned)
	if !isWithinRoot(destRoot, target) {
		return "", false, fmt.Errorf("tar entry resolves outside destination: %q", rawName)
	}
	return target, false, nil
}

func validateSymlinkTarget(destRoot, linkPath, linkTarget string) error {
	if linkTarget == "" {
		return fmt.Errorf("symlink %s has empty target", linkPath)
	}
	if filepath.IsAbs(linkTarget) {
		return fmt.Errorf("symlink %s uses absolute target %q", linkPath, linkTarget)
	}
	resolved := filepath.Clean(filepath.Join(filepath.Dir(linkPath), filepath.FromSlash(linkTarget)))
	if !isWithinRoot(destRoot, resolved) {
		return fmt.Errorf("symlink %s target %q escapes destination", linkPath, linkTarget)
	}
	return nil
}

func isWithinRoot(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// copySecretDir recursively copies regular files/directories from a mounted
// Kubernetes Secret directory into dstDir, dereferencing top-level symlinks
// into ..data while skipping Kubernetes atomic-writer ..* metadata entries.
func copySecretDir(srcDir, dstDir string) error {
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return fmt.Errorf("read dir %s: %w", srcDir, err)
	}

	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "..") {
			continue
		}

		srcPath := filepath.Join(srcDir, name)
		dstPath := filepath.Join(dstDir, name)

		info, err := os.Stat(srcPath)
		if err != nil {
			return fmt.Errorf("stat %s: %w", srcPath, err)
		}

		if info.IsDir() {
			if err := os.MkdirAll(dstPath, 0o700); err != nil {
				return fmt.Errorf("create dir %s: %w", dstPath, err)
			}
			if err := copySecretDir(srcPath, dstPath); err != nil {
				return err
			}
			continue
		}

		if info.Mode().IsRegular() {
			if err := copyFile(srcPath, dstPath, 0o600); err != nil {
				return err
			}
		}
	}

	return nil
}

func copyFile(srcPath, dstPath string, mode fs.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o700); err != nil {
		return fmt.Errorf("create parent dir for %s: %w", dstPath, err)
	}

	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("open %s: %w", srcPath, err)
	}
	defer src.Close()

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return fmt.Errorf("open %s for writing: %w", dstPath, err)
	}

	_, copyErr := io.Copy(dst, src)
	closeErr := dst.Close()
	if copyErr != nil {
		return fmt.Errorf("copy %s to %s: %w", srcPath, dstPath, copyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close %s: %w", dstPath, closeErr)
	}
	if err := os.Chmod(dstPath, mode); err != nil {
		return fmt.Errorf("chmod %s: %w", dstPath, err)
	}
	return nil
}

// minAgyVersion is the first agy that applies permission deny rules to ACP
// sessions. Before it the Brain's lockdown was not enforced.
var minAgyVersion = [3]int{1, 5, 30}

// checkAgyVersion refuses the output of "agy --version" when it names a
// version older than minAgyVersion, or none.
func checkAgyVersion(output string) error {
	fields := strings.Fields(output)
	if len(fields) == 0 {
		return errors.New("agy printed no version")
	}
	text := strings.TrimPrefix(fields[len(fields)-1], "v")
	parts := strings.SplitN(text, ".", 3)
	if len(parts) != 3 {
		return fmt.Errorf("agy version %q is not major.minor.patch", text)
	}
	var got [3]int
	for i, part := range parts {
		// A patch may carry a suffix, as in 1.6.0-rc1.
		digits := part
		if j := strings.IndexFunc(part, func(r rune) bool { return r < '0' || r > '9' }); j >= 0 {
			digits = part[:j]
		}
		n, err := strconv.Atoi(digits)
		if err != nil {
			return fmt.Errorf("agy version %q is not major.minor.patch", text)
		}
		got[i] = n
	}
	for i := range got {
		if got[i] != minAgyVersion[i] {
			if got[i] < minAgyVersion[i] {
				return fmt.Errorf("agy %s is older than %d.%d.%d, which does not enforce deny rules under ACP",
					text, minAgyVersion[0], minAgyVersion[1], minAgyVersion[2])
			}
			return nil
		}
	}
	return nil
}
