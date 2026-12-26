package app

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadWorkspaces(t *testing.T) {
	write := func(body string) string {
		path := filepath.Join(t.TempDir(), "workspaces.json")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	ws, secrets, err := LoadWorkspaces(write(`{"default":"ws_app","workspaces":[
		{"workspaceId":"ws_app","name":"acme/app","location":"https://github.com/acme/app.git","defaultRef":"main","tokenSecret":"repo-app"},
		{"workspaceId":"ws_pub","name":"acme/public","location":"https://github.com/acme/public.git"}]}`), false)
	if err != nil {
		t.Fatal(err)
	}
	if ws.Default != "ws_app" || len(ws.Items) != 2 || ws.Items[0].Kind != "git_remote" || ws.Items[0].DefaultRef != "main" ||
		len(secrets) != 1 || secrets["ws_app"] != "repo-app" {
		t.Fatalf("%+v %v", ws, secrets)
	}
	for name, body := range map[string]string{
		"not JSON":           `workspaces: []`,
		"no id":              `{"workspaces":[{"name":"x","location":"https://example.com/x.git"}]}`,
		"duplicate id":       `{"workspaces":[{"workspaceId":"a","name":"x","location":"https://example.com/x.git"},{"workspaceId":"a","name":"y","location":"https://example.com/y.git"}]}`,
		"ssh location":       `{"workspaces":[{"workspaceId":"a","name":"x","location":"git@github.com:acme/x.git"}]}`,
		"credentials in URL": `{"workspaces":[{"workspaceId":"a","name":"x","location":"https://u:p@example.com/x.git"}]}`,
		"unknown default":    `{"default":"b","workspaces":[{"workspaceId":"a","name":"x","location":"https://example.com/x.git"}]}`,
	} {
		if _, _, err := LoadWorkspaces(write(body), false); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	plain := write(`{"workspaces":[{"workspaceId":"a","name":"x","location":"git://git.test.svc:9418/x.git"}]}`)
	if _, _, err := LoadWorkspaces(plain, false); err == nil {
		t.Error("a git:// location was accepted")
	}
	if _, _, err := LoadWorkspaces(plain, true); err != nil {
		t.Errorf("a git:// location with insecure on: %v", err)
	}
}
