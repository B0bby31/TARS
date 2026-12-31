package v1alpha1

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestSkillPackJSONRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		pack SkillPack
	}{
		{
			name: "oci source",
			pack: SkillPack{
				TypeMeta: TypeMeta{
					APIVersion: APIVersion,
					Kind:       KindSkillPack,
				},
				Metadata: ObjectMeta{
					Name:      "core-workflows",
					Namespace: "agent-orchestrator",
				},
				Spec: SkillPackSpec{
					Description: "Immutable OCI skill and policy pack.",
					Source: SkillPackSource{
						OCI: &OCISource{
							Reference:  "ghcr.io/b0bby31/tars-skill-pack-core:sha-1a2b3c4",
							PullPolicy: "IfNotPresent",
						},
					},
				},
			},
		},
		{
			name: "configMapRef source",
			pack: SkillPack{
				TypeMeta: TypeMeta{
					APIVersion: APIVersion,
					Kind:       KindSkillPack,
				},
				Metadata: ObjectMeta{
					Name:      "local-policies",
					Namespace: "agent-orchestrator",
				},
				Spec: SkillPackSpec{
					Description: "Small local skills and persona policies managed via ConfigMap.",
					Source: SkillPackSource{
						ConfigMapRef: &ConfigMapRef{
							Name: "tars-local-skills",
						},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.pack)
			if err != nil {
				t.Fatalf("marshal SkillPack: %v", err)
			}

			var decoded SkillPack
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("unmarshal SkillPack: %v", err)
			}

			if !reflect.DeepEqual(decoded, tc.pack) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", decoded, tc.pack)
			}
		})
	}
}

func boolPtr(v bool) *bool { return &v }

func TestAgentProfileJSONRoundTrip(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","required":["risk_level","approved"],"properties":{"risk_level":{"type":"string"},"approved":{"type":"boolean"}}}`)

	cases := []struct {
		name    string
		profile AgentProfile
	}{
		{
			name: "worker profile with outputSchema",
			profile: AgentProfile{
				TypeMeta: TypeMeta{
					APIVersion: APIVersion,
					Kind:       KindAgentProfile,
				},
				Metadata: ObjectMeta{
					Name:      "security-reviewer",
					Namespace: "agent-orchestrator",
				},
				Spec: AgentProfileSpec{
					Description: "Read-only security audit.",
					Role:        "reviewer",
					Skills: []SkillRef{
						{SkillPackRef: "core-workflows", Path: "skills/security-review"},
					},
					PolicyFrom: &PolicyFromRef{
						SkillPackRef: "local-policies",
						Path:         "policies/security-reviewer.md",
					},
					Capabilities: &ProfileCapabilities{
						WorkspaceRead: boolPtr(true),
						WebTools:      boolPtr(false),
						SlashCommands: boolPtr(false),
					},
					Defaults: &ProfileDefaults{
						Harness: "claude",
						Model:   "claude-sonnet-4-6",
					},
					AllowedHarnesses: []string{"claude", "agy"},
					Hands: HandsSpec{
						Provider:     "agent-sandbox",
						Warmpool:     "tars-session-readonly",
						Namespace:    "agent-sandboxes",
						WorkspaceDir: "/workspace/repo",
						ReadOnly:     true,
						AllowedTools: []string{
							"mcp(sandbox/read_file)",
							"mcp(sandbox/list_files)",
						},
					},
					Sandbox: &SandboxSpec{
						WarmPool:  "tars-session-readonly",
						LiveViews: []string{"terminal_pty"},
						Hibernate: true,
					},
					Limits: &LimitsSpec{
						DefaultRunTimeoutSeconds: 900,
						MaxRunTimeoutSeconds:     3600,
						DefaultIdleTTLSeconds:    120,
						MaxIdleTTLSeconds:        600,
						MaxLifetimeSeconds:       14400,
					},
					OutputSchema:   schema,
					PromptTemplate: "{{prompt}}",
				},
			},
		},
		{
			name: "meta-orchestrator profile",
			profile: AgentProfile{
				TypeMeta: TypeMeta{
					APIVersion: APIVersion,
					Kind:       KindAgentProfile,
				},
				Metadata: ObjectMeta{
					Name:      "orchestrator",
					Namespace: "agent-orchestrator",
				},
				Spec: AgentProfileSpec{
					Description: "Meta-orchestrator agent.",
					Role:        "orchestrator",
					Policy:      "# Orchestrator Policy",
					Capabilities: &ProfileCapabilities{
						WorkspaceRead: boolPtr(false),
						WebTools:      boolPtr(false),
						SlashCommands: boolPtr(false),
					},
					Hands: HandsSpec{
						Provider:     "none",
						AllowedTools: []string{"mcp(tars/*)"},
					},
					Orchestration: &OrchestrationSpec{
						AllowSpawn:           true,
						MaxChildren:          5,
						AllowedChildProfiles: []string{"k8s-gitops", "security-reviewer"},
					},
					PromptTemplate: "{{prompt}}",
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.profile)
			if err != nil {
				t.Fatalf("marshal AgentProfile: %v", err)
			}

			var decoded AgentProfile
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("unmarshal AgentProfile: %v", err)
			}

			if !reflect.DeepEqual(decoded, tc.profile) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", decoded, tc.profile)
			}
		})
	}
}
