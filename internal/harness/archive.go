package harness

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// SeededAgySettingsPath returns where Stage writes the rendered agy settings.
func SeededAgySettingsPath(homeDir string) string {
	return filepath.Join(homeDir, ".gemini", "antigravity-cli", "settings.json")
}

// ExtractTarGzSafely extracts a gzip-compressed tar archive from tarPath into
// destDir, keeping all entries inside destDir with private modes (0700/0600)
// and rejecting path traversal or escaping (including chained) symlinks.
func ExtractTarGzSafely(tarPath, destDir string, maxBytes int64) error {
	f, err := os.Open(tarPath)
	if err != nil {
		return fmt.Errorf("open archive %s: %w", tarPath, err)
	}
	defer f.Close()
	return extractTarGz(f, destDir, maxBytes)
}

// ExtractTarGzBytes extracts an in-memory gzip-compressed tar archive into
// destDir with the same containment guarantees as ExtractTarGzSafely.
func ExtractTarGzBytes(raw []byte, destDir string, maxBytes int64) error {
	return extractTarGz(bytes.NewReader(raw), destDir, maxBytes)
}

func extractTarGz(r io.Reader, destDir string, maxBytes int64) error {
	cleanDest, err := filepath.Abs(destDir)
	if err != nil {
		return fmt.Errorf("resolve destination path: %w", err)
	}
	if err := os.MkdirAll(cleanDest, 0o700); err != nil {
		return fmt.Errorf("create destination %s: %w", cleanDest, err)
	}
	// Everything is written beneath this root: a link an earlier entry
	// made, whatever it points at, does not lead a later one outside.
	root, err := os.OpenRoot(cleanDest)
	if err != nil {
		return fmt.Errorf("open destination %s: %w", cleanDest, err)
	}
	defer root.Close()

	gzr, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("open gzip stream: %w", err)
	}
	defer gzr.Close()

	tr := tar.NewReader(gzr)
	var totalWritten int64
	var links []string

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
		name, err := filepath.Rel(cleanDest, targetPath)
		if err != nil {
			return err
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := root.MkdirAll(name, 0o700); err != nil {
				return fmt.Errorf("create dir %s: %w", targetPath, err)
			}
			if err := root.Chmod(name, 0o700); err != nil {
				return fmt.Errorf("chmod dir %s: %w", targetPath, err)
			}
		case tar.TypeReg:
			if err := root.MkdirAll(filepath.Dir(name), 0o700); err != nil {
				return fmt.Errorf("create parent dir for %s: %w", targetPath, err)
			}
			remaining := maxBytes - totalWritten
			if remaining < 0 || hdr.Size > remaining {
				return fmt.Errorf("archive exceeds max extracted size (%d bytes)", maxBytes)
			}
			out, err := root.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				return fmt.Errorf("create file %s: %w", targetPath, err)
			}
			n, copyErr := io.Copy(out, io.LimitReader(tr, remaining+1))
			chmodErr := out.Chmod(0o600)
			closeErr := out.Close()
			if copyErr != nil {
				return fmt.Errorf("write file %s: %w", targetPath, copyErr)
			}
			if chmodErr != nil {
				return fmt.Errorf("chmod file %s: %w", targetPath, chmodErr)
			}
			if closeErr != nil {
				return fmt.Errorf("close file %s: %w", targetPath, closeErr)
			}
			totalWritten += n
			if totalWritten > maxBytes {
				return fmt.Errorf("archive exceeds max extracted size (%d bytes)", maxBytes)
			}
		case tar.TypeSymlink:
			if err := ValidateSymlinkTarget(cleanDest, targetPath, hdr.Linkname); err != nil {
				return err
			}
			if err := root.MkdirAll(filepath.Dir(name), 0o700); err != nil {
				return fmt.Errorf("create parent dir for symlink %s: %w", targetPath, err)
			}
			_ = root.Remove(name)
			if err := root.Symlink(hdr.Linkname, name); err != nil {
				return fmt.Errorf("create symlink %s: %w", targetPath, err)
			}
			links = append(links, name)
		case tar.TypeXHeader, tar.TypeXGlobalHeader:
			continue
		default:
			return fmt.Errorf("unsupported tar entry type %q for %s", hdr.Typeflag, hdr.Name)
		}
	}

	// Verify chained symlinks cannot lead outside destDir.
	for _, name := range links {
		if _, err := root.Stat(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			_ = root.Remove(name)
			return fmt.Errorf("symlink %s leads outside the destination: %w", name, err)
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
	if !IsWithinRoot(destRoot, target) {
		return "", false, fmt.Errorf("tar entry resolves outside destination: %q", rawName)
	}
	return target, false, nil
}

// ValidateSymlinkTarget ensures linkTarget is relative and resolves inside destRoot.
func ValidateSymlinkTarget(destRoot, linkPath, linkTarget string) error {
	if linkTarget == "" {
		return fmt.Errorf("symlink %s has empty target", linkPath)
	}
	if filepath.IsAbs(linkTarget) {
		return fmt.Errorf("symlink %s uses absolute target %q", linkPath, linkTarget)
	}
	resolved := filepath.Clean(filepath.Join(filepath.Dir(linkPath), filepath.FromSlash(linkTarget)))
	if !IsWithinRoot(destRoot, resolved) {
		return fmt.Errorf("symlink %s target %q escapes destination", linkPath, linkTarget)
	}
	return nil
}

// IsWithinRoot reports whether path is equal to or nested beneath root.
func IsWithinRoot(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// minAgyVersion is the first agy release that enforces permission deny rules
// under ACP sessions.
var minAgyVersion = [3]int{1, 5, 30}

// CheckAgyVersion refuses output of "agy --version" older than 1.5.30
// (including pre-releases of 1.5.30).
func CheckAgyVersion(output string) error {
	fields := strings.Fields(output)
	if len(fields) == 0 {
		return errors.New("agy printed no version")
	}
	text := strings.TrimPrefix(fields[len(fields)-1], "v")
	parts := strings.SplitN(text, ".", 3)
	if len(parts) != 3 {
		return fmt.Errorf("agy version %q is not major.minor.patch", text)
	}
	suffix := ""
	if j := strings.IndexFunc(parts[2], func(r rune) bool { return r < '0' || r > '9' }); j >= 0 {
		parts[2], suffix = parts[2][:j], parts[2][j:]
	}
	var got [3]int
	for i, part := range parts {
		n, err := strconv.Atoi(part)
		if err != nil {
			return fmt.Errorf("agy version %q is not major.minor.patch", text)
		}
		got[i] = n
	}
	older := suffix != "" && !strings.HasPrefix(suffix, "+")
	for i := range got {
		if got[i] != minAgyVersion[i] {
			older = got[i] < minAgyVersion[i]
			break
		}
	}
	if older {
		return fmt.Errorf("agy %s is older than %d.%d.%d, which does not enforce deny rules under ACP",
			text, minAgyVersion[0], minAgyVersion[1], minAgyVersion[2])
	}
	return nil
}

var (
	agyAlwaysDenyRules = []string{"command(*)", "write_file(*)"}
	agyWebDenyRules    = []string{"read_url(*)", "execute_url(*)", "download_url(*)"}
)

// RenderAgySettings loads baseSettingsPath (if present) and applies
// harness-agnostic Capabilities strictly monotonically (command(*) and
// write_file(*) are always denied).
func RenderAgySettings(baseSettingsPath string, caps Capabilities) ([]byte, error) {
	settings := map[string]any{}
	if baseSettingsPath != "" {
		raw, err := os.ReadFile(baseSettingsPath)
		switch {
		case err == nil:
			if err := json.Unmarshal(raw, &settings); err != nil {
				return nil, fmt.Errorf("parse base settings %s: %w", baseSettingsPath, err)
			}
			if settings == nil {
				return nil, fmt.Errorf("base settings %s must be a JSON object", baseSettingsPath)
			}
		case errors.Is(err, os.ErrNotExist):
		default:
			return nil, fmt.Errorf("read base settings %s: %w", baseSettingsPath, err)
		}
	}
	delete(settings, "$schema")

	perms := map[string]any{}
	if existing, ok := settings["permissions"]; ok {
		m, ok := existing.(map[string]any)
		if !ok {
			return nil, errors.New("base settings: permissions must be an object")
		}
		perms = m
	}
	allow, err := stringSlice(perms["allow"])
	if err != nil {
		return nil, fmt.Errorf("base settings: permissions.allow: %w", err)
	}
	deny, err := stringSlice(perms["deny"])
	if err != nil {
		return nil, fmt.Errorf("base settings: permissions.deny: %w", err)
	}
	deny = appendMissing(deny, agyAlwaysDenyRules...)
	if !caps.WorkspaceRead {
		deny = appendMissing(deny, "read_file(*)")
		allow = slices.DeleteFunc(allow, func(s string) bool { return s == "read_file(*)" })
	}
	if !caps.WebTools {
		deny = appendMissing(deny, agyWebDenyRules...)
	}
	if len(allow) > 0 || perms["allow"] != nil {
		perms["allow"] = allow
	}
	perms["deny"] = deny
	settings["permissions"] = perms
	if !caps.SlashCommands {
		settings["disableSlashCommands"] = true
	}
	return json.MarshalIndent(settings, "", "  ")
}

func stringSlice(v any) ([]string, error) {
	if v == nil {
		return nil, nil
	}
	items, ok := v.([]any)
	if !ok {
		return nil, errors.New("must be a list of strings")
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		s, ok := item.(string)
		if !ok {
			return nil, errors.New("must be a list of strings")
		}
		out = append(out, s)
	}
	return out, nil
}

func appendMissing(list []string, items ...string) []string {
	for _, item := range items {
		if !slices.Contains(list, item) {
			list = append(list, item)
		}
	}
	return list
}
