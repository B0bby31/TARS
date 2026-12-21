package app

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/pkg/api"
)

// workspacesFile is the operator's list of repositories.
type workspacesFile struct {
	// Default is the workspace of a session that names none; optional.
	Default    string `json:"default,omitempty"`
	Workspaces []struct {
		WorkspaceID string `json:"workspaceId"`
		Name        string `json:"name"`
		Location    string `json:"location"`
		DefaultRef  string `json:"defaultRef,omitempty"`
		// TokenSecret names the Secret whose "token" key is the repository
		// token; empty for a public repository.
		TokenSecret string `json:"tokenSecret,omitempty"`
	} `json:"workspaces"`
}

// LoadWorkspaces reads the workspaces file: the workspaces, and the token
// Secret of each that has one. insecure also allows git:// and http://
// locations, for tests against a git server inside the cluster.
func LoadWorkspaces(path string, insecure bool) (*engine.Workspaces, map[string]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	var file workspacesFile
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", path, err)
	}
	out, secrets := &engine.Workspaces{Default: file.Default}, map[string]string{}
	seen := map[string]bool{}
	for i, w := range file.Workspaces {
		at := fmt.Sprintf("%s: workspaces[%d]", path, i)
		u, err := url.Parse(w.Location)
		switch {
		case w.WorkspaceID == "" || w.Name == "":
			return nil, nil, fmt.Errorf("%s: workspaceId and name are required", at)
		case seen[w.WorkspaceID]:
			return nil, nil, fmt.Errorf("%s: workspaceId %q is used twice", at, w.WorkspaceID)
		case err != nil || u.Host == "" || u.User != nil ||
			(u.Scheme != "https" && !(insecure && (u.Scheme == "git" || u.Scheme == "http"))):
			return nil, nil, fmt.Errorf("%s: location must be an https URL without credentials", at)
		}
		seen[w.WorkspaceID] = true
		out.Items = append(out.Items, api.Workspace{
			WorkspaceID: w.WorkspaceID, Name: w.Name, Kind: api.WorkspaceKindGitRemote, Location: w.Location, DefaultRef: w.DefaultRef,
		})
		if w.TokenSecret != "" {
			secrets[w.WorkspaceID] = w.TokenSecret
		}
	}
	if file.Default != "" && !seen[file.Default] {
		return nil, nil, fmt.Errorf("%s: default %q is not a listed workspace", path, file.Default)
	}
	return out, secrets, nil
}
