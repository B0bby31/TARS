package orchestrator

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"

	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
)

var (
	// AgentProfileGVR identifies the namespaced AgentProfile CRD.
	AgentProfileGVR = schema.GroupVersionResource{Group: v1alpha1.GroupName, Version: v1alpha1.Version, Resource: "agentprofiles"}
	// SkillPackGVR identifies the namespaced SkillPack CRD.
	SkillPackGVR = schema.GroupVersionResource{Group: v1alpha1.GroupName, Version: v1alpha1.Version, Resource: "skillpacks"}
)

// InformerProfileSource serves AgentProfile and SkillPack CRs from dynamic
// informers watching a single namespace, so applying, editing or deleting a CR
// takes effect without restarting tars-orchestrator.
type InformerProfileSource struct {
	namespace  string
	factory    dynamicinformer.DynamicSharedInformerFactory
	profiles   cache.SharedIndexInformer
	skillPacks cache.SharedIndexInformer
}

// NewInformerProfileSource creates the informers. Call Start to begin watching.
func NewInformerProfileSource(client dynamic.Interface, namespace string, resync time.Duration) *InformerProfileSource {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, resync, namespace, nil)
	s := &InformerProfileSource{
		namespace:  namespace,
		factory:    factory,
		profiles:   factory.ForResource(AgentProfileGVR).Informer(),
		skillPacks: factory.ForResource(SkillPackGVR).Informer(),
	}
	logEvents(s.profiles, v1alpha1.KindAgentProfile)
	logEvents(s.skillPacks, v1alpha1.KindSkillPack)
	return s
}

// Start begins watching until ctx is cancelled. It does not block.
func (s *InformerProfileSource) Start(ctx context.Context) {
	s.factory.Start(ctx.Done())
}

// HasSynced implements ProfileSource.
func (s *InformerProfileSource) HasSynced() bool {
	return s.profiles.HasSynced() && s.skillPacks.HasSynced()
}

// GetProfile implements ProfileSource.
func (s *InformerProfileSource) GetProfile(name string) (*v1alpha1.AgentProfile, bool) {
	var p v1alpha1.AgentProfile
	if !s.get(s.profiles, name, &p) {
		return nil, false
	}
	return &p, true
}

// ListProfiles implements ProfileSource.
func (s *InformerProfileSource) ListProfiles() []*v1alpha1.AgentProfile {
	var out []*v1alpha1.AgentProfile
	for _, obj := range s.profiles.GetStore().List() {
		var p v1alpha1.AgentProfile
		if decodeUnstructured(obj, &p) {
			out = append(out, &p)
		}
	}
	return out
}

// GetSkillPack implements ProfileSource.
func (s *InformerProfileSource) GetSkillPack(name string) (*v1alpha1.SkillPack, bool) {
	var p v1alpha1.SkillPack
	if !s.get(s.skillPacks, name, &p) {
		return nil, false
	}
	return &p, true
}

func (s *InformerProfileSource) get(informer cache.SharedIndexInformer, name string, out any) bool {
	obj, exists, err := informer.GetStore().GetByKey(s.namespace + "/" + name)
	if err != nil || !exists {
		return false
	}
	return decodeUnstructured(obj, out)
}

// decodeUnstructured converts an informer object into a typed CR via JSON. The
// CRD's OpenAPI schema already validated the shape, so failures are logged and
// the object is treated as absent.
func decodeUnstructured(obj any, out any) bool {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return false
	}
	raw, err := u.MarshalJSON()
	if err == nil {
		err = json.Unmarshal(raw, out)
	}
	if err != nil {
		slog.Warn("ignoring undecodable custom resource",
			"kind", u.GetKind(), "namespace", u.GetNamespace(), "name", u.GetName(), "error", err)
		return false
	}
	return true
}

func logEvents(informer cache.SharedIndexInformer, kind string) {
	logObj := func(msg string, obj any) {
		if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
			obj = tombstone.Obj
		}
		if u, ok := obj.(*unstructured.Unstructured); ok {
			slog.Info(msg, "kind", kind, "name", u.GetName(), "generation", u.GetGeneration())
		}
	}
	_, _ = informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { logObj("custom resource loaded", obj) },
		UpdateFunc: func(_, obj any) { logObj("custom resource updated", obj) },
		DeleteFunc: func(obj any) { logObj("custom resource removed", obj) },
	})
}
