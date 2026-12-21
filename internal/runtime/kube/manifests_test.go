package kube

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/b0bby31/tars/internal/artifacts"
	"github.com/b0bby31/tars/internal/controlmcp"
	"github.com/b0bby31/tars/internal/hands"
	"github.com/b0bby31/tars/internal/leader"
	"github.com/b0bby31/tars/internal/relay"
	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
	"github.com/b0bby31/tars/pkg/contract"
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

// TestViewManifests keeps deploy/views, and the view settings of the
// ordinary sandboxes, in step with Hands and the stream proxy.
func TestViewManifests(t *testing.T) {
	env := func(container map[string]any, name string) string {
		v, _ := named(container["env"], name)["value"].(string)
		return v
	}
	handsOf := func(docs []map[string]any, template string) map[string]any {
		for _, doc := range docs {
			if doc["kind"] == "SandboxTemplate" && dig(doc, "metadata", "name") == template {
				return named(dig(doc, "spec", "podTemplate", "spec", "containers"), "hands")
			}
		}
		t.Fatalf("no template %s", template)
		return nil
	}
	views := documents(t, "views/views.yaml")
	kinds := map[string]map[string]any{}
	for _, doc := range views {
		kinds[doc["kind"].(string)+"/"+dig(doc, "metadata", "name").(string)] = doc
	}

	// The proxy holds nothing and finds sandboxes through the router.
	pod := dig(kinds["Deployment/tars-stream-proxy"], "spec", "template", "spec")
	proxy := named(dig(pod, "containers"), "proxy")
	if dig(pod, "automountServiceAccountToken") != false || proxy == nil || proxy["envFrom"] != nil {
		t.Fatalf("the stream proxy's pod: %v", pod)
	}
	for _, e := range proxy["env"].([]any) {
		if e.(map[string]any)["valueFrom"] != nil {
			t.Errorf("the stream proxy reads %v from somewhere", e)
		}
	}
	for _, v := range dig(pod, "volumes").([]any) {
		if v.(map[string]any)["secret"] != nil {
			t.Errorf("the stream proxy mounts a secret: %v", v)
		}
	}
	if !strings.HasPrefix(env(proxy, "TARS_SANDBOX_ROUTER_URL"), "ws://sandbox-router-svc.") || env(proxy, "TARS_SANDBOX_NAMESPACE") != "agent-sandboxes" ||
		!strings.HasPrefix(env(proxy, "TARS_VIEWER_PUBLIC_KEYS_FILE"), "/etc/tars/viewer/") {
		t.Errorf("the stream proxy's environment: %v", proxy["env"])
	}

	// Sandboxes serve views on the port the proxy asks the router for,
	// and the policy admits the router there and nowhere else.
	const viewPort = "8001" // tars-stream-proxy's TARS_VIEW_PORT default
	desktop := handsOf(views, "tars-session-desktop")
	worker := handsOf(documents(t, "sandboxes/sandboxes.yaml"), "tars-session-worker")
	for name, c := range map[string]map[string]any{"desktop": desktop, "worker": worker} {
		if env(c, "HANDS_VIEW_PORT") != viewPort || named(c["ports"], "views")["containerPort"] != float64(8001) {
			t.Errorf("%s: view port: %v %v", name, env(c, "HANDS_VIEW_PORT"), c["ports"])
		}
	}
	if env(desktop, "HANDS_DESKTOP") != "true" || env(worker, "HANDS_DESKTOP") != "" || !strings.HasSuffix(desktop["image"].(string), "/hands-desktop:latest") {
		t.Errorf("which sandboxes have a screen: desktop %v, worker %v", desktop["env"], env(worker, "HANDS_DESKTOP"))
	}
	if _, _, err := (hands.Desktop{Geometry: env(desktop, "HANDS_DESKTOP_GEOMETRY")}).Size(); err != nil {
		t.Error(err)
	}
	rule := dig(kinds["CiliumNetworkPolicy/tars-session-views"], "spec", "ingress").([]any)
	if len(rule) != 1 || dig(rule[0], "toPorts").([]any)[0].(map[string]any)["ports"].([]any)[0].(map[string]any)["port"] != viewPort ||
		dig(rule[0], "fromEndpoints").([]any)[0].(map[string]any)["matchLabels"].(map[string]any)["app.kubernetes.io/name"] != "sandbox-router" {
		t.Errorf("who reaches the view port: %v", rule)
	}

	// Profiles declare the views their sandboxes serve.
	declared := func(docs []map[string]any, profile string) (pool string, views []any) {
		for _, doc := range docs {
			if doc["kind"] == "AgentProfile" && dig(doc, "metadata", "name") == profile {
				pool, _ = dig(doc, "spec", "sandbox", "warmPool").(string)
				views, _ = dig(doc, "spec", "sandbox", "liveViews").([]any)
			}
		}
		return pool, views
	}
	if pool, v := declared(views, "browser"); pool != "tars-session-desktop" || len(v) != 2 || kinds["SandboxWarmPool/tars-session-desktop"] == nil {
		t.Errorf("the browser profile: pool %q, views %v", pool, v)
	}
	if pool, v := declared(documents(t, "profiles/profiles.yaml"), "default"); pool != "tars-session-worker" || len(v) != 1 || v[0] != "terminal_pty" {
		t.Errorf("the default profile: pool %q, views %v", pool, v)
	}
}

// TestHibernationManifests: the pool of the profile that hibernates keeps
// the workspace and the harness's sessions on claims, the harness's
// sessions are the Brain's alone, and the orchestrator may suspend.
func TestHibernationManifests(t *testing.T) {
	docs := documents(t, "hibernation/hibernation.yaml")
	kinds := map[string]map[string]any{}
	for _, doc := range docs {
		kinds[doc["kind"].(string)+"/"+dig(doc, "metadata", "name").(string)] = doc
	}
	profile := kinds["AgentProfile/resumable"]
	pool, _ := dig(profile, "spec", "sandbox", "warmPool").(string)
	if dig(profile, "spec", "sandbox", "hibernate") != true || kinds["SandboxWarmPool/"+pool] == nil {
		t.Fatalf("the profile's sandbox: %v", dig(profile, "spec", "sandbox"))
	}
	name, _ := dig(kinds["SandboxWarmPool/"+pool], "spec", "sandboxTemplateRef", "name").(string)
	template := kinds["SandboxTemplate/"+name]
	if template == nil {
		t.Fatalf("no template %q", name)
	}
	claims := map[string]bool{}
	for _, c := range dig(template, "spec", "volumeClaimTemplates").([]any) {
		claims[dig(c.(map[string]any), "metadata", "name").(string)] = true
	}
	if !claims["workspace"] || !claims["brain-state"] || len(claims) != 2 {
		t.Fatalf("volume claim templates: %v", claims)
	}
	pod := dig(template, "spec", "podTemplate", "spec")
	for _, v := range dig(pod, "volumes").([]any) {
		if claims[v.(map[string]any)["name"].(string)] {
			t.Errorf("%v is a claim and a pod volume", v)
		}
	}
	mounts := func(container string) map[string]string {
		out := map[string]string{}
		for _, m := range named(dig(pod, "containers"), container)["volumeMounts"].([]any) {
			out[m.(map[string]any)["name"].(string)] = m.(map[string]any)["mountPath"].(string)
		}
		return out
	}
	brain, hands := mounts("brain"), mounts("hands")
	if brain["brain-state"] != "/home/brain/.claude/projects" || brain["workspace"] != "/workspace" || hands["workspace"] != "/workspace" {
		t.Errorf("mounts: brain %v, hands %v", brain, hands)
	}
	if _, ok := hands["brain-state"]; ok {
		t.Error("Hands mounts the harness's sessions")
	}
	// The default pools keep nothing: their profiles must not say they do.
	for _, doc := range documents(t, "profiles/profiles.yaml") {
		if dig(doc, "spec", "sandbox", "hibernate") == true {
			t.Errorf("profile %v hibernates on a pool without claims", dig(doc, "metadata", "name"))
		}
	}
	// Suspending is a patch of the Sandbox.
	allowed := false
	for _, doc := range documents(t, "helmrelease/orchestrator.yaml") {
		if doc["kind"] != "Role" && doc["kind"] != "ClusterRole" {
			continue
		}
		rules, _ := doc["rules"].([]any)
		for _, r := range rules {
			rule := r.(map[string]any)
			if fmt.Sprint(rule["apiGroups"]) == "[agents.x-k8s.io]" && strings.Contains(fmt.Sprint(rule["resources"]), "sandboxes") &&
				strings.Contains(fmt.Sprint(rule["verbs"]), "patch") {
				allowed = true
			}
		}
	}
	if !allowed {
		t.Error("the orchestrator may not patch sandboxes")
	}
}

// TestAgyManifests: the agy pool seeds the Brain's home in an init
// container that alone mounts the login, the profile's configuration is
// one the runner accepts, and the image's settings name the MCP servers a
// session is given.
func TestAgyManifests(t *testing.T) {
	docs := documents(t, "agy/agy.yaml")
	kinds := map[string]map[string]any{}
	for _, doc := range docs {
		kinds[doc["kind"].(string)+"/"+dig(doc, "metadata", "name").(string)] = doc
	}
	profile := kinds["AgentProfile/agy"]
	pool, _ := dig(profile, "spec", "sandbox", "warmPool").(string)
	template, _ := dig(kinds["SandboxWarmPool/"+pool], "spec", "sandboxTemplateRef", "name").(string)
	pod := dig(kinds["SandboxTemplate/"+template], "spec", "podTemplate", "spec")
	if dig(profile, "spec", "brain", "harness") != "agy" || pod == nil {
		t.Fatalf("profile %v, pool %q, template %q", dig(profile, "spec"), pool, template)
	}
	mounts := func(c map[string]any) map[string]string {
		out := map[string]string{}
		for _, m := range c["volumeMounts"].([]any) {
			out[m.(map[string]any)["name"].(string)] = m.(map[string]any)["mountPath"].(string)
		}
		return out
	}
	seed := named(dig(pod, "initContainers"), "seed-home")
	brain := named(dig(pod, "containers"), "brain")
	handsC := named(dig(pod, "containers"), "hands")
	if seed == nil || brain == nil || handsC == nil {
		t.Fatalf("containers: %v", pod)
	}
	if seed["image"] != brain["image"] || seed["image"] != dig(profile, "spec", "brain", "image") || fmt.Sprint(seed["args"]) != "[seed-home]" {
		t.Errorf("seed-home runs %v %v, the brain %v", seed["image"], seed["args"], brain["image"])
	}
	// The runner's defaults: its home, the bundle and the profile's files.
	if m := mounts(seed); m["brain-home"] != "/home/brain" || m["oauth-seed"] != "/oauth-seed" || m["profile-cfg"] != contract.ProfileCfgDir {
		t.Errorf("seed-home mounts %v", m)
	}
	if m := mounts(brain); m["brain-home"] != "/home/brain" || m["oauth-seed"] != "" || brain["envFrom"] != nil {
		t.Errorf("the brain mounts %v and reads its environment from %v", m, brain["envFrom"])
	}
	if m := mounts(handsC); m["brain-home"] != "" || m["oauth-seed"] != "" || m["profile-cfg"] != "" {
		t.Errorf("Hands mounts %v", m)
	}
	for _, c := range []map[string]any{seed, brain} {
		sc := c["securityContext"].(map[string]any)
		if sc["readOnlyRootFilesystem"] != true || sc["allowPrivilegeEscalation"] != false || sc["runAsUser"] != float64(65532) {
			t.Errorf("%v: security context %v", c["name"], sc)
		}
	}

	files, _ := dig(kinds["ConfigMap/tars-agy-profile"], "data").(map[string]any)
	var caps contract.Capabilities
	raw, _ := files[contract.CapabilitiesFile].(string)
	if err := contract.DecodeObject([]byte(raw), &caps, true); err != nil {
		t.Fatalf("%s: %v", contract.CapabilitiesFile, err)
	}
	if err := caps.Validate(); err != nil {
		t.Fatal(err)
	}
	if policy, _ := files[contract.PolicyFile].(string); strings.TrimSpace(policy) == "" {
		t.Errorf("no %s", contract.PolicyFile)
	}
	for name := range files {
		if name != contract.CapabilitiesFile && name != contract.PolicyFile && name != contract.SkillsFile {
			t.Errorf("the runner reads no %s", name)
		}
	}

	// The image: what it allows without asking is reading and the MCP
	// servers a session gets; running and writing are denied outright.
	rawSettings, err := os.ReadFile(filepath.Join("..", "..", "..", "build", "agy-brain", "settings.json"))
	if err != nil {
		t.Fatal(err)
	}
	var settings struct {
		AllowNonWorkspaceAccess *bool `json:"allowNonWorkspaceAccess"`
		Permissions             struct {
			Allow []string `json:"allow"`
			Deny  []string `json:"deny"`
		} `json:"permissions"`
	}
	if err := json.Unmarshal(rawSettings, &settings); err != nil {
		t.Fatal(err)
	}
	want := []string{"read_file(*)", "mcp(hands/*)", "mcp(" + controlmcp.ServerName + "/*)", "mcp(" + resulttool.ServerName + "/*)"}
	if fmt.Sprint(settings.Permissions.Allow) != fmt.Sprint(want) {
		t.Errorf("the image allows %v, a session's servers are %v", settings.Permissions.Allow, want)
	}
	for _, rule := range []string{"command(*)", "write_file(*)"} {
		if !slices.Contains(settings.Permissions.Deny, rule) {
			t.Errorf("the image does not deny %s", rule)
		}
	}
	if settings.AllowNonWorkspaceAccess == nil || *settings.AllowNonWorkspaceAccess {
		t.Error("the image lets the harness out of the workspace")
	}
	dockerfile, err := os.ReadFile(filepath.Join("..", "..", "..", "build", "agy-brain.Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		`HOME="/home/brain"`,
		`CMD ["relay", "/usr/local/bin/agy", "--settings", "/home/brain/.gemini/antigravity-cli/settings.json", "acp", "--disable-telemetry"]`,
	} {
		if !strings.Contains(string(dockerfile), line) {
			t.Errorf("the image has no %s", line)
		}
	}
}

// TestChartCRDs keeps the chart's copies of the CRDs the same as deploy's.
func TestChartCRDs(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	files, err := filepath.Glob(filepath.Join(root, "deploy", "crds", "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no CRDs under deploy: %v", err)
	}
	copies, _ := filepath.Glob(filepath.Join(root, "charts", "tars", "crds", "*.yaml"))
	if len(copies) != len(files) {
		t.Fatalf("deploy has %d CRDs, the chart %d", len(files), len(copies))
	}
	for _, file := range files {
		want, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(root, "charts", "tars", "crds", filepath.Base(file)))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Errorf("charts/tars/crds/%s differs from deploy/crds: copy it again", filepath.Base(file))
		}
	}
}
