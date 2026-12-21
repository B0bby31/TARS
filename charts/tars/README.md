# tars

Installs TARS: the orchestrator, the session sandbox pools and the agent profiles. It renders the same objects as the manifests under `deploy/`.

The chart has not been installed on a cluster yet.

## Before installing

| Needed | For |
| --- | --- |
| [agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox) with its extensions (`SandboxTemplate`, `SandboxWarmPool`, `SandboxClaim`) | Every sandbox. The install fails without its CRDs. |
| PostgreSQL, reachable directly (no transaction-mode pooler) | The orchestrator. |
| A `kata` RuntimeClass and nodes labelled `tars.io/node-pool: sandboxes`, tainted `tars.io/sandbox` | The default sandbox placement. Clear `sandboxes.runtimeClassName`, `nodeSelector` and `tolerations` to do without. |
| Cilium | `networkPolicies.enabled`. |
| agent-sandbox's sandbox router | `views.enabled`. |
| A StorageClass | Pools with `persistence.enabled` (hibernation). |

## Install

```sh
helm install tars ./charts/tars \
  --namespace agent-orchestrator --create-namespace \
  --set auth.apiToken="$TARS_API_TOKEN" \
  --set auth.databaseUrl="$DATABASE_URL" \
  --set sandboxes.brainCredentials.env.ANTHROPIC_API_KEY="$ANTHROPIC_API_KEY"
```

Secrets can be yours instead: `auth.existingSecret`, `sandboxes.brainCredentials.existingSecret`, `artifacts.existingSecret`, `views.signingKey.existingSecret`. The keys each must hold are in `values.yaml`.

Helm creates the release namespace without Pod Security labels; the chart's pods meet `restricted`, so label it if you enforce that. The sandbox namespace is created with them.

## What the values control

| Values | Result |
| --- | --- |
| `image.tag` | The tag of every TARS image, such as a preview build: `--set image.tag=pr-21`. |
| `workspaces.items` | The repositories sessions may work in. The orchestrator's Role is limited to the token Secrets they name. |
| `sandboxes.pools.<key>` | One `SandboxTemplate` and `SandboxWarmPool` named `tars-session-<key>`. `worker`, `readonly` and `lead` are on; `desktop`, `resumable` and `agy` are off. |
| `profiles.<name>` | One `AgentProfile`, on the pool it names. The chart fills in what must agree with the pool: harness, Brain image, Hands, hibernation and views. Set a profile to `null` to drop it. |
| `artifacts` | The S3-compatible bucket. Without one the artifacts capability is off. |
| `views` | The stream proxy and the keys viewer tokens are signed with. |
| `networkPolicies`, `sandboxes.networkPolicy` | Cilium policies, or agent-sandbox's own policy per sandbox. With neither, nothing here restricts the network. |

## A test cluster

Without Kata, Cilium or a model credential, with the scripted Brain image (`-e2e`) of a preview build:

```yaml
image:
  tag: pr-21
auth:
  apiToken: dev-token
  databaseUrl: postgres://tars:password@postgres:5432/tars
orchestrator:
  replicas: 1
  insecureWorkspaces: true # only for git:// or http:// repositories
workspaces:
  default: ws_fixture
  items:
    - workspaceId: ws_fixture
      name: e2e/fixture
      location: git://git.example.svc.cluster.local:9418/fixture.git
      defaultRef: main
sandboxes:
  runtimeClassName: ""
  nodeSelector: null
  tolerations: null
  insecureRepositories: true
  images:
    brain:
      tag: pr-21-e2e
  networkPolicy:
    managed: true
```

## CRDs

`crds/` holds `AgentProfile` and `SkillPack`. Helm installs them with the first install and never updates them: after a chart upgrade that changes them, run `kubectl apply -f charts/tars/crds/`. They are copies of `deploy/crds/`, which a test keeps the same.
