package hands

import (
	"fmt"
	"path"
	"path/filepath"
	"strings"
)

// Deterministic guardrails enforced inside the execution boundary, regardless
// of what a Brain harness sends (docs/TARS_V2_PLAN.md §3.3).
//
// PROTECTED_PATHS only constrains the file tools (write_file, edit_file).
// run_command can still write anywhere in the workspace, so it is a guard
// against accidental edits, not a security boundary on writable templates;
// pair it with branch protection / CODEOWNERS. HANDS_READ_ONLY removes
// run_command as well and is the hard boundary.

// errReadOnly is returned by mutating tools when HANDS_READ_ONLY is set.
func errReadOnly(tool string) error {
	return workspaceErr("%s is disabled: tars-hands is read-only (HANDS_READ_ONLY=true)", tool)
}

// checkWritable rejects mutation of target (an absolute, symlink-resolved path
// inside the workspace) when Hands is read-only or the path is protected.
func (t *Tools) checkWritable(tool, rawPath, target string) error {
	if t.cfg.ReadOnly {
		return errReadOnly(tool)
	}
	if pattern, ok := t.protectedBy(target); ok {
		return workspaceErr("%s refused: path %q is protected by PROTECTED_PATHS pattern %q", tool, rawPath, pattern)
	}
	return nil
}

// protectedBy reports the first protected pattern matching target. Patterns are
// matched against the path relative to the repository and relative to the
// workspace root, so both "repo-relative" and "workspace-relative" patterns work.
func (t *Tools) protectedBy(target string) (string, bool) {
	var rels []string
	for _, base := range []string{t.cfg.RepoDir, t.cfg.WorkspaceRoot} {
		if base == "" {
			continue
		}
		resolvedBase, err := resolveWithAncestors(base)
		if err != nil || !isWithinWorkspace(resolvedBase, target) {
			continue
		}
		rel, err := filepath.Rel(resolvedBase, target)
		if err != nil || rel == "." {
			continue
		}
		rels = append(rels, filepath.ToSlash(rel))
	}
	patterns := append(append([]string{}, AlwaysProtectedPaths...), t.cfg.ProtectedPaths...)
	for _, pattern := range patterns {
		for _, rel := range rels {
			if matchProtected(pattern, rel) {
				return pattern, true
			}
		}
	}
	return "", false
}

// matchProtected reports whether rel (slash-separated, relative) or any of its
// ancestor directories matches pattern. Semantics:
//   - "**" matches zero or more path segments; other segments use path.Match.
//   - A pattern containing "/" is anchored at the base directory.
//   - A pattern without "/" (e.g. "*.pem", ".env") matches at any depth.
//   - Matching a directory protects everything beneath it.
func matchProtected(pattern, rel string) bool {
	pattern = strings.Trim(pattern, "/")
	if !strings.Contains(pattern, "/") && pattern != "**" {
		pattern = "**/" + pattern
	}
	pat := strings.Split(pattern, "/")
	segs := strings.Split(strings.Trim(rel, "/"), "/")
	for n := len(segs); n >= 1; n-- {
		if matchSegments(pat, segs[:n]) {
			return true
		}
	}
	return false
}

func matchSegments(pat, segs []string) bool {
	for len(pat) > 0 {
		if pat[0] == "**" {
			rest := pat[1:]
			for i := 0; i <= len(segs); i++ {
				if matchSegments(rest, segs[i:]) {
					return true
				}
			}
			return false
		}
		if len(segs) == 0 {
			return false
		}
		if ok, err := path.Match(pat[0], segs[0]); err != nil || !ok {
			return false
		}
		pat, segs = pat[1:], segs[1:]
	}
	return len(segs) == 0
}

func validateGlob(pattern string) error {
	for _, seg := range strings.Split(pattern, "/") {
		if seg == "" {
			return fmt.Errorf("empty path segment")
		}
		// Paths are compared after cleaning, so these would silently match nothing.
		if seg == "." || seg == ".." {
			return fmt.Errorf("%q segments are not allowed; write the path relative to the repository", seg)
		}
		if seg == "**" {
			continue
		}
		if strings.Contains(seg, "**") {
			return fmt.Errorf("%q: ** must be a whole path segment", seg)
		}
		if _, err := path.Match(seg, ""); err != nil {
			return fmt.Errorf("%q: %w", seg, err)
		}
	}
	return nil
}
