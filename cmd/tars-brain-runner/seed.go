package main

import (
	"archive/tar"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/b0bby31/tars/pkg/contract"
)

const maxTarExtractBytes int64 = 64 << 20 // 64 MiB

type seedConfig struct {
	HomeDir       string
	OAuthSeedDir  string
	TaskCfgDir    string
	TaskSecretDir string
	SkillPacksDir string
	SettingsFile  string
}

func seedHome(cfg seedConfig) error {
	if cfg.HomeDir == "" {
		return errors.New("home directory must not be empty")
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

	if err := seedMCPConfig(
		cfg.TaskCfgDir,
		cfg.TaskSecretDir,
		filepath.Join(geminiConfigDir, contract.MCPConfigFile),
	); err != nil {
		return fmt.Errorf("seed %s: %w", contract.MCPConfigFile, err)
	}

	manifest, err := loadSkillsManifest(cfg.TaskCfgDir)
	if err != nil {
		return err
	}

	policySrc, policyLabel, err := resolvePolicySource(cfg, manifest)
	if err != nil {
		return err
	}
	if err := copyFile(policySrc, filepath.Join(geminiDir, "GEMINI.md"), 0o600); err != nil {
		return fmt.Errorf("copy policy %s: %w", policyLabel, err)
	}

	if err := seedSkills(cfg.SkillPacksDir, geminiConfigDir, manifest); err != nil {
		return fmt.Errorf("seed skills: %w", err)
	}

	// Render agy settings from the image's base settings plus the task's
	// harness-neutral capabilities.json (Brain Contract).
	settings, err := buildAgySettings(cfg.SettingsFile, filepath.Join(cfg.TaskCfgDir, contract.CapabilitiesFile))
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

// seededSettingsPath is where seed-home writes the task's agy settings; run
// passes it to agy via --settings.
func seededSettingsPath(homeDir string) string {
	return filepath.Join(homeDir, ".gemini", "antigravity-cli", "settings.json")
}

func seedMCPConfig(taskCfgDir, taskSecretDir, dstPath string) error {
	srcPath := filepath.Join(taskCfgDir, contract.MCPConfigFile)
	if taskSecretDir == "" {
		return copyFile(srcPath, dstPath, 0o600)
	}
	tokenPath := filepath.Join(taskSecretDir, contract.MCPTokenFile)
	rawToken, err := os.ReadFile(tokenPath)
	if errors.Is(err, os.ErrNotExist) {
		return copyFile(srcPath, dstPath, 0o600)
	}
	if err != nil {
		return fmt.Errorf("read task MCP token %s: %w", tokenPath, err)
	}
	token := strings.TrimSpace(string(rawToken))
	if token == "" {
		return errors.New("task MCP token is empty")
	}

	rawCfg, err := os.ReadFile(srcPath)
	if err != nil {
		return fmt.Errorf("read %s: %w", srcPath, err)
	}
	var mcpCfg contract.MCPConfig
	if err := contract.DecodeObject(rawCfg, &mcpCfg, true); err != nil {
		return fmt.Errorf("parse %s: %w", contract.MCPConfigFile, err)
	}
	if err := mcpCfg.Validate(); err != nil {
		return fmt.Errorf("validate %s: %w", contract.MCPConfigFile, err)
	}
	srv, ok := mcpCfg.MCPServers["tars"]
	if !ok {
		return errors.New(`mcp_config.json missing "tars" server for task token`)
	}
	if srv.Headers == nil {
		srv.Headers = make(map[string]string, 1)
	}
	srv.Headers["Authorization"] = "Bearer " + token
	mcpCfg.MCPServers["tars"] = srv

	if err := mcpCfg.Validate(); err != nil {
		return fmt.Errorf("validate rendered %s: %w", contract.MCPConfigFile, err)
	}
	rendered, err := json.MarshalIndent(mcpCfg, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal %s: %w", contract.MCPConfigFile, err)
	}
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o700); err != nil {
		return fmt.Errorf("create dir for %s: %w", dstPath, err)
	}
	if err := os.WriteFile(dstPath, rendered, 0o600); err != nil {
		return fmt.Errorf("write %s: %w", dstPath, err)
	}
	if err := os.Chmod(dstPath, 0o600); err != nil {
		return fmt.Errorf("chmod %s: %w", dstPath, err)
	}
	return nil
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
