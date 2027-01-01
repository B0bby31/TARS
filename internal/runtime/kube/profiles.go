package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"

	"github.com/b0bby31/tars/internal/engine"
	"github.com/b0bby31/tars/internal/harness"
	"github.com/b0bby31/tars/internal/resulttool"
	"github.com/b0bby31/tars/pkg/agui"
	"github.com/b0bby31/tars/pkg/api"
	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
)

var profileGVR = schema.GroupVersionResource{Group: v1alpha1.GroupName, Version: v1alpha1.Version, Resource: "agentprofiles"}

// DefaultLimits bound a profile that sets none.
var DefaultLimits = api.ProfileLimits{
	DefaultRunTimeoutSeconds: 900, MaxRunTimeoutSeconds: 3600,
	DefaultIdleTTLSeconds: 300, MaxIdleTTLSeconds: 1800, MaxLifetimeSeconds: 14400,
}

// Profiles reads AgentProfile objects and the warm pools they name. It
// implements engine.Profiles.
type Profiles struct {
	profileNamespace, sandboxNamespace string
	profiles, pools                    cache.SharedIndexInformer
	start                              func(stop <-chan struct{})
}

// NewProfiles watches AgentProfile objects in profileNamespace and warm
// pools in sandboxNamespace.
func NewProfiles(client dynamic.Interface, profileNamespace, sandboxNamespace string, resync time.Duration) *Profiles {
	pf := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, resync, profileNamespace, nil)
	sf := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, resync, sandboxNamespace, nil)
	p := &Profiles{
		profileNamespace: profileNamespace, sandboxNamespace: sandboxNamespace,
		profiles: pf.ForResource(profileGVR).Informer(),
		pools:    sf.ForResource(poolGVR).Informer(),
	}
	p.start = func(stop <-chan struct{}) { pf.Start(stop); sf.Start(stop) }
	return p
}

// Start runs the informers until ctx is done, and waits up to wait for
// their first listing.
func (p *Profiles) Start(ctx context.Context, wait time.Duration) error {
	p.start(ctx.Done())
	synced, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if !cache.WaitForCacheSync(synced.Done(), p.profiles.HasSynced, p.pools.HasSynced) {
		return fmt.Errorf("profiles and warm pools were not listed within %s", wait)
	}
	return nil
}

// Synced reports whether profiles and warm pools have been listed.
func (p *Profiles) Synced() bool { return p.profiles.HasSynced() && p.pools.HasSynced() }

func (p *Profiles) spec(name string) (*v1alpha1.AgentProfile, bool) {
	obj, ok, err := p.profiles.GetStore().GetByKey(p.profileNamespace + "/" + name)
	if err != nil || !ok {
		return nil, false
	}
	return decodeProfile(obj)
}

func decodeProfile(obj any) (*v1alpha1.AgentProfile, bool) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, false
	}
	var out v1alpha1.AgentProfile
	raw, err := u.MarshalJSON()
	if err == nil {
		err = json.Unmarshal(raw, &out)
	}
	if err != nil {
		slog.Warn("ignoring an undecodable AgentProfile", "name", u.GetName(), "error", err)
		return nil, false
	}
	return &out, true
}

func (p *Profiles) poolExists(name string) bool {
	_, ok, err := p.pools.GetStore().GetByKey(p.sandboxNamespace + "/" + name)
	return err == nil && ok
}

// Get implements engine.Profiles.
func (p *Profiles) Get(name string) (api.Profile, bool) {
	spec, ok := p.spec(name)
	if !ok {
		return api.Profile{}, false
	}
	return p.convert(spec), true
}

// List implements engine.Profiles.
func (p *Profiles) List() []api.Profile {
	var out []api.Profile
	for _, obj := range p.profiles.GetStore().List() {
		if spec, ok := decodeProfile(obj); ok {
			out = append(out, p.convert(spec))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Sandbox says how a profile's sandbox is built; it is Runtime.Sandboxes.
func (p *Profiles) Sandbox(name string) (Sandbox, bool) {
	spec, ok := p.spec(name)
	if !ok {
		return Sandbox{}, false
	}
	return sandboxOf(spec), true
}

func sandboxOf(spec *v1alpha1.AgentProfile) Sandbox {
	out := Sandbox{
		Hands:      spec.Spec.Hands.Provider != "none",
		Policy:     spec.Spec.Policy,
		PolicyFrom: spec.Spec.PolicyFrom,
		Skills:     append([]v1alpha1.SkillRef(nil), spec.Spec.Skills...),
	}
	if spec.Spec.Sandbox != nil {
		out.WarmPool = spec.Spec.Sandbox.WarmPool
	}
	if spec.Spec.Capabilities != nil {
		out.Capabilities = *spec.Spec.Capabilities
	}
	return out
}

func resolvedCapabilities(s Sandbox) harness.Capabilities {
	caps := harness.Capabilities{WorkspaceRead: s.Hands}
	if s.Capabilities.WorkspaceRead != nil {
		caps.WorkspaceRead = *s.Capabilities.WorkspaceRead
	}
	if s.Capabilities.WebTools != nil {
		caps.WebTools = *s.Capabilities.WebTools
	}
	if s.Capabilities.SlashCommands != nil {
		caps.SlashCommands = *s.Capabilities.SlashCommands
	}
	return caps
}

// ResolvesChildInterrupts implements engine.ChildInterruptPolicy.
func (p *Profiles) ResolvesChildInterrupts(name string) bool {
	spec, ok := p.spec(name)
	return ok && spec.Spec.Orchestration != nil && spec.Spec.Orchestration.ResolveChildInterrupts
}

// UsesWorkspace reports whether a profile works on a repository: one
// without Hands does not.
func (p *Profiles) UsesWorkspace(name string) bool {
	sandbox, ok := p.Sandbox(name)
	return ok && sandbox.Hands
}

func (p *Profiles) convert(in *v1alpha1.AgentProfile) api.Profile {
	spec := in.Spec
	role := spec.Role
	if role == "" {
		role = "agent"
	}
	out := api.Profile{
		Name: in.Metadata.Name, Description: spec.Description, Limits: DefaultLimits,
		Capabilities: agui.AgentCapabilities{
			Identity:  &agui.IdentityCapabilities{Name: in.Metadata.Name, Type: role},
			Transport: &agui.TransportCapabilities{Streaming: agui.Ptr(true)},
		},
		Orchestration: api.ProfileOrchestration{AllowedChildProfiles: []string{}},
	}
	if len(spec.AllowedHarnesses) > 0 {
		out.AllowedHarnesses = append([]string(nil), spec.AllowedHarnesses...)
	}
	if d := spec.Defaults; d != nil {
		out.Defaults = &api.ProfileDefaults{Harness: d.Harness, Model: d.Model}
	}
	if o := spec.Orchestration; o != nil {
		out.Orchestration.AllowSpawn = o.AllowSpawn
		out.Orchestration.MaxChildren = int64(o.MaxChildren)
		out.Orchestration.AllowedChildProfiles = append(out.Orchestration.AllowedChildProfiles, o.AllowedChildProfiles...)
	}
	if len(spec.OutputSchema) > 0 && string(spec.OutputSchema) != "null" {
		// The result tool compiles it in the sandbox; a schema it would
		// refuse there is a problem here.
		if err := json.Unmarshal(spec.OutputSchema, &out.OutputSchema); err != nil {
			out.Problems = append(out.Problems, "spec.outputSchema is not a JSON object")
		} else if _, err := resulttool.Compile(json.RawMessage(spec.OutputSchema)); err != nil {
			out.Problems = append(out.Problems, "spec.outputSchema is not a JSON Schema: "+err.Error())
		} else {
			out.Capabilities.Output = &agui.OutputCapabilities{StructuredOutput: agui.Ptr(true)}
		}
	}
	if l := spec.Limits; l != nil {
		set := func(dst *int64, v int64) {
			if v > 0 {
				*dst = v
			}
		}
		set(&out.Limits.DefaultRunTimeoutSeconds, l.DefaultRunTimeoutSeconds)
		set(&out.Limits.MaxRunTimeoutSeconds, l.MaxRunTimeoutSeconds)
		set(&out.Limits.DefaultIdleTTLSeconds, l.DefaultIdleTTLSeconds)
		set(&out.Limits.MaxIdleTTLSeconds, l.MaxIdleTTLSeconds)
		set(&out.Limits.MaxLifetimeSeconds, l.MaxLifetimeSeconds)
	}
	if out.Limits.DefaultRunTimeoutSeconds > out.Limits.MaxRunTimeoutSeconds {
		out.Problems = append(out.Problems, "spec.limits: defaultRunTimeoutSeconds is above maxRunTimeoutSeconds")
	}
	if out.Limits.DefaultIdleTTLSeconds > out.Limits.MaxIdleTTLSeconds {
		out.Problems = append(out.Problems, "spec.limits: defaultIdleTtlSeconds is above maxIdleTtlSeconds")
	}
	if s := spec.Sandbox; s != nil && len(s.LiveViews) > 0 {
		views := []any{}
		for _, kind := range s.LiveViews {
			if kind != engine.ViewVNC && kind != engine.ViewTerminal {
				out.Problems = append(out.Problems, fmt.Sprintf("spec.sandbox.liveViews: %q is not a kind of view", kind))
				continue
			}
			if spec.Hands.Provider == "none" {
				out.Problems = append(out.Problems, "spec.sandbox.liveViews: a profile without Hands has nothing to watch")
				break
			}
			views = append(views, kind)
		}
		out.Capabilities.Custom = map[string]any{"liveViews": views}
	}
	if s := spec.Sandbox; s != nil && s.Hibernate {
		if out.Capabilities.Custom == nil {
			out.Capabilities.Custom = map[string]any{}
		}
		out.Capabilities.Custom["hibernation"] = true
	}
	switch sandbox := sandboxOf(in); {
	case sandbox.WarmPool == "":
		out.Problems = append(out.Problems, "spec.sandbox.warmPool is not set")
	case !p.poolExists(sandbox.WarmPool):
		out.Problems = append(out.Problems, fmt.Sprintf("warm pool %q does not exist in namespace %s", sandbox.WarmPool, p.sandboxNamespace))
	}
	if o := out.Orchestration; o.AllowSpawn && len(o.AllowedChildProfiles) == 0 {
		out.Warnings = append(out.Warnings, "spec.orchestration.allowSpawn is set but allowedChildProfiles is empty")
	}
	out.Runnable = len(out.Problems) == 0
	return out
}
