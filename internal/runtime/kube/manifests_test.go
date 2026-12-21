package kube

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/b0bby31/tars/internal/artifacts"
	"github.com/b0bby31/tars/internal/hands"
	"github.com/b0bby31/tars/internal/leader"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
)

// documents reads a multi-document manifest under deploy.
func documents(t *testing.T, name string) []map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "deploy", filepath.FromSlash(name)))
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for _, doc := range strings.Split(string(raw), "\n---\n") {
		var obj map[string]any
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if obj != nil {
			out = append(out, obj)
		}
	}
	return out
}

func dig(obj any, path ...string) any {
	for _, key := range path {
		m, _ := obj.(map[string]any)
		obj = m[key]
	}
	return obj
}

func named(list any, name string) map[string]any {
	items, _ := list.([]any)
	for _, item := range items {
		if m, _ := item.(map[string]any); m["name"] == name {
			return m
		}
	}
	return nil
}

// TestSessionManifests keeps deploy in step with what the runtime
// assumes about a sandbox pod.
func TestSessionManifests(t *testing.T) {
	templates, pools := map[string]map[string]any{}, map[string]string{}
	for _, obj := range documents(t, "sandboxes/sandboxes.yaml") {
		name, _ := dig(obj, "metadata", "name").(string)
		switch obj["kind"] {
		case "SandboxTemplate":
			templates[name] = obj
		case "SandboxWarmPool":
			pools[name], _ = dig(obj, "spec", "sandboxTemplateRef", "name").(string)
		}
	}
	if len(templates) == 0 {
		t.Fatal("no sandbox templates")
	}
	env := func(container map[string]any, name string) string {
		v, _ := named(container["env"], name)["value"].(string)
		return v
	}
	mount := func(container map[string]any, volume string) map[string]any {
		return named(container["volumeMounts"], volume)
	}
	audience := func(spec any, volume string) any {
		sources, _ := dig(named(dig(spec, "volumes"), volume), "projected", "sources").([]any)
		if len(sources) != 1 {
			return nil
		}
		return dig(sources[0], "serviceAccountToken", "audience")
	}
	for name, tpl := range templates {
		spec := dig(tpl, "spec", "podTemplate", "spec")
		brain, hnd := named(dig(spec, "containers"), "brain"), named(dig(spec, "containers"), "hands")
		if brain == nil {
			t.Fatalf("%s: needs a brain container", name)
		}
		if dig(spec, "automountServiceAccountToken") != false || dig(spec, "runtimeClassName") != "kata" {
			t.Errorf("%s: must run under Kata without an automounted token", name)
		}
		if !strings.HasSuffix(env(brain, "TARS_ATTACH_URL"), ":8081"+relay.AttachPath) {
			t.Errorf("%s: TARS_ATTACH_URL = %q", name, env(brain, "TARS_ATTACH_URL"))
		}
		if audience(spec, "attach-token") != AudienceAttach || mount(brain, "attach-token") == nil ||
			strings.TrimSuffix(env(brain, "TARS_ATTACH_TOKEN_FILE"), "/token") != mount(brain, "attach-token")["mountPath"] {
			t.Errorf("%s: the brain's attach token does not match the runtime", name)
		}
		if w := mount(brain, "workspace"); w["mountPath"] != WorkspaceDir || w["readOnly"] != true {
			t.Errorf("%s: the brain must mount the workspace read-only at %s", name, WorkspaceDir)
		}
		if sc := brain["securityContext"]; brain["envFrom"] == nil || dig(sc, "readOnlyRootFilesystem") != true || dig(sc, "allowPrivilegeEscalation") != false {
			t.Errorf("%s: the brain takes the model credential and is hardened", name)
		}
		control := dig(tpl, "spec", "podTemplate", "metadata", "labels", "tars.io/control-plane") == "true"
		if hnd == nil {
			// An agent that delegates: no Hands, and nothing of Hands'.
			if !control || env(brain, "TARS_HANDS_PREPARE_URL") != "" || named(dig(spec, "volumes"), "workspace-token") != nil {
				t.Errorf("%s: a sandbox without hands reaches the control plane and holds no workspace token", name)
			}
			continue
		}
		if control {
			t.Errorf("%s: a sandbox with hands must not reach the API's port", name)
		}
		if env(brain, "TARS_HANDS_PREPARE_URL") != strings.TrimSuffix(HandsURL, "/mcp")+hands.PreparePath {
			t.Errorf("%s: TARS_HANDS_PREPARE_URL = %q", name, env(brain, "TARS_HANDS_PREPARE_URL"))
		}
		if !strings.HasSuffix(env(hnd, "TARS_ARTIFACT_URL"), ":8081"+artifacts.BeginPath) {
			t.Errorf("%s: TARS_ARTIFACT_URL = %q", name, env(hnd, "TARS_ARTIFACT_URL"))
		}
		if !strings.HasSuffix(env(hnd, "TARS_WORKSPACE_TOKEN_URL"), ":8081"+WorkspaceTokenPath) || env(hnd, "HANDS_PREPARE") != "true" || env(hnd, "REPO_DIR") != WorkspaceDir {
			t.Errorf("%s: the hands environment does not match the runtime", name)
		}
		if audience(spec, "attach-token") != AudienceAttach || audience(spec, "workspace-token") != AudienceWorkspace {
			t.Errorf("%s: token audiences do not match the runtime", name)
		}
		// Each container sees its own token and nothing of the other's.
		if mount(brain, "attach-token") == nil || mount(brain, "workspace-token") != nil ||
			mount(hnd, "workspace-token") == nil || mount(hnd, "attach-token") != nil {
			t.Errorf("%s: each container must mount only its own token", name)
		}
		if strings.TrimSuffix(env(brain, "TARS_ATTACH_TOKEN_FILE"), "/token") != mount(brain, "attach-token")["mountPath"] ||
			strings.TrimSuffix(env(hnd, "TARS_WORKSPACE_TOKEN_FILE"), "/token") != mount(hnd, "workspace-token")["mountPath"] {
			t.Errorf("%s: a token file is not where its volume is mounted", name)
		}
		if w := mount(brain, "workspace"); w["mountPath"] != WorkspaceDir || w["readOnly"] != true {
			t.Errorf("%s: the brain must mount the workspace read-only at %s", name, WorkspaceDir)
		}
		if w := mount(hnd, "workspace"); w["mountPath"] != WorkspaceDir || w["readOnly"] == true {
			t.Errorf("%s: hands must mount the workspace read-write at %s", name, WorkspaceDir)
		}
		// The model credential is the Brain's alone.
		if brain["envFrom"] == nil || hnd["envFrom"] != nil {
			t.Errorf("%s: only the brain takes the model credential", name)
		}
		for _, c := range []map[string]any{brain, hnd} {
			sc := c["securityContext"]
			if dig(sc, "readOnlyRootFilesystem") != true || dig(sc, "allowPrivilegeEscalation") != false {
				t.Errorf("%s/%s: not hardened", name, c["name"])
			}
		}
	}

	profiles := documents(t, "profiles/profiles.yaml")
	if len(profiles) == 0 {
		t.Fatal("no profiles")
	}
	hasDefault := false
	spawning, workers := map[string]string{}, map[string]bool{}
	for _, obj := range profiles {
		raw, _ := json.Marshal(obj)
		var p v1alpha1.AgentProfile
		if err := json.Unmarshal(raw, &p); err != nil {
			t.Fatal(err)
		}
		name := p.Metadata.Name
		hasDefault = hasDefault || name == "default"
		if p.Spec.Sandbox == nil || pools[p.Spec.Sandbox.WarmPool] == "" {
			t.Errorf("profile %s names no warm pool of sandboxes.yaml", name)
			continue
		}
		tpl := templates[pools[p.Spec.Sandbox.WarmPool]]
		if tpl == nil {
			t.Errorf("profile %s: its pool has no template", name)
			continue
		}
		hnd := named(dig(tpl, "spec", "podTemplate", "spec", "containers"), "hands")
		spawns := p.Spec.Orchestration != nil && p.Spec.Orchestration.AllowSpawn
		control := dig(tpl, "spec", "podTemplate", "metadata", "labels", "tars.io/control-plane") == "true"
		if spawns != control || spawns != (hnd == nil) || (hnd == nil) != (p.Spec.Hands.Provider == "none") {
			t.Errorf("profile %s: a profile spawns exactly when it has no hands and its sandbox reaches the control plane", name)
		}
		if spawns {
			for _, child := range p.Spec.Orchestration.AllowedChildProfiles {
				spawning[child] = name
			}
			if len(p.Spec.Orchestration.AllowedChildProfiles) == 0 {
				t.Errorf("profile %s spawns but allows no child profile", name)
			}
		} else {
			workers[name] = true
		}
		if want := map[bool]string{true: "true", false: "false"}[p.Spec.Hands.ReadOnly]; hnd != nil && env(hnd, "HANDS_READ_ONLY") != want {
			t.Errorf("profile %s: hands.readOnly is %v but its template sets HANDS_READ_ONLY=%s", name, p.Spec.Hands.ReadOnly, env(hnd, "HANDS_READ_ONLY"))
		}
		var meta map[string]any
		if err := json.Unmarshal(p.Spec.Brain.SessionMeta, &meta); err != nil || meta == nil {
			t.Errorf("profile %s: brain.sessionMeta is not an object", name)
		}
		if l := p.Spec.Limits; l == nil || l.MaxIdleTTLSeconds == 0 {
			t.Errorf("profile %s: set limits.maxIdleTtlSeconds; an idle session holds a sandbox", name)
		}
	}
	if !hasDefault {
		t.Error("a request without a profile needs the one named default")
	}
	for child, parent := range spawning {
		if !workers[child] {
			t.Errorf("profile %s may spawn %q, which is not a profile that can be a child", parent, child)
		}
	}
}

// TestReleaseRunsReplicas keeps the release in step with what more than one
// replica needs: the lease they contend for, and a name for each.
func TestReleaseRunsReplicas(t *testing.T) {
	release := documents(t, "helmrelease/orchestrator.yaml")[0]
	controller := dig(release, "spec", "values", "controllers", "orchestrator")
	if n, _ := dig(controller, "replicas").(float64); n < 2 {
		t.Errorf("replicas = %v", dig(controller, "replicas"))
	}
	if dig(controller, "containers", "app", "env", "POD_NAME", "valueFrom", "fieldRef", "fieldPath") != "metadata.name" {
		t.Error("replicas need POD_NAME to tell each other apart")
	}
	rules, _ := dig(release, "spec", "values", "rbac", "roles", "orchestrator", "rules").([]any)
	granted := false
	for _, rule := range rules {
		names, _ := dig(rule, "resourceNames").([]any)
		verbs, _ := dig(rule, "verbs").([]any)
		if len(names) == 1 && names[0] == leader.LeaseName && len(verbs) == 2 {
			granted = true
		}
	}
	if !granted {
		t.Errorf("the role does not let a replica hold the lease %s", leader.LeaseName)
	}
}
