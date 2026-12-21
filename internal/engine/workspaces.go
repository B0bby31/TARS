package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"

	"github.com/b0bby31/tars/internal/store"
	"github.com/b0bby31/tars/pkg/api"
)

// Workspaces are the repositories sessions can work on.
type Workspaces struct {
	Items []api.Workspace
	// Default is the workspace of a session that names none; empty means
	// such a session has no workspace.
	Default string
	// Unused reports a profile that works on no codebase, such as a
	// Meta-Orchestrator. Nil means every profile takes a workspace.
	Unused func(profile api.Profile) bool
}

// List returns the workspaces sorted by name.
func (w *Workspaces) List() []api.Workspace {
	out := append([]api.Workspace(nil), w.Items...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].WorkspaceID < out[j].WorkspaceID
	})
	return out
}

func (w *Workspaces) get(id string) (api.Workspace, bool) {
	for _, item := range w.Items {
		if item.WorkspaceID == id {
			return item, true
		}
	}
	return api.Workspace{}, false
}

// Workspaces returns the configured workspaces, sorted by name.
func (e *Engine) Workspaces() []api.Workspace {
	if e.cfg.Workspaces == nil {
		return nil
	}
	return e.cfg.Workspaces.List()
}

// DefaultBranchPrefix starts the branch of a session that names no prefix.
const DefaultBranchPrefix = "tars/"

// refOK reports whether s may be used in a git ref name. It is stricter
// than git: what it lets through is safe on a command line as well.
func refOK(s string, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if len(s) > 200 || strings.HasPrefix(s, "-") || strings.HasPrefix(s, "/") || strings.Contains(s, "..") ||
		strings.Contains(s, "//") || strings.Contains(s, "@{") || strings.HasSuffix(s, ".lock") || strings.HasSuffix(s, ".") {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-' || r == '_' || r == '.' || r == '/':
		default:
			return false
		}
	}
	return true
}

// branchSuffix names a session in a branch: what of its id is safe, and a
// hash that keeps two ids apart.
func branchSuffix(sessionID string) string {
	var b strings.Builder
	for _, r := range sessionID {
		if b.Len() >= 24 {
			break
		}
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-' || r == '_':
			b.WriteRune(r)
		}
	}
	sum := sha256.Sum256([]byte(sessionID))
	if b.Len() > 0 {
		b.WriteByte('-')
	}
	b.WriteString(hex.EncodeToString(sum[:4]))
	return b.String()
}

// placeWorkspace resolves the workspace of a new session.
func (e *Engine) placeWorkspace(s *store.Session, profile api.Profile, opt *api.SessionOptionsWorkspace) error {
	ws := e.cfg.Workspaces
	if ws == nil {
		return nil
	}
	uses := ws.Unused == nil || !ws.Unused(profile)
	id := ws.Default
	if opt != nil {
		if !uses {
			return invalid("profile %q does not work on a workspace", profile.Name)
		}
		id = opt.WorkspaceID
	}
	if !uses || id == "" {
		return nil
	}
	w, ok := ws.get(id)
	if !ok {
		// POST /v1/sessions documents no 404, so this is an invalid option.
		err := invalid("workspace %q does not exist", id)
		err.Details = map[string]any{"workspaceId": id}
		return err
	}
	out := &api.SessionWorkspace{WorkspaceID: w.WorkspaceID, Location: w.Location, Ref: w.DefaultRef, BranchPrefix: DefaultBranchPrefix}
	if opt != nil {
		if !refOK(opt.Ref, true) {
			return invalid("forwardedProps.session.workspace.ref is not a usable git ref")
		}
		if !refOK(strings.TrimSuffix(opt.BranchPrefix, "/"), true) {
			return invalid("forwardedProps.session.workspace.branchPrefix is not usable in a branch name")
		}
		if opt.Ref != "" {
			out.Ref = opt.Ref
		}
		if opt.BranchPrefix != "" {
			out.BranchPrefix = opt.BranchPrefix
		}
	}
	out.BranchName = out.BranchPrefix + branchSuffix(s.ID)
	s.Workspace = out
	return nil
}
