# tars

Installs TARS: the orchestrator, the session sandbox pools and the agent profiles. It renders the same objects as the manifests under `deploy/`.

## Before installing

| Needed | For |
| --- | --- |
| [agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox) with its extensions (`SandboxTemplate`, `SandboxWarmPool`, `SandboxClaim`) | Every sandbox. The install fails without its CRDs. |
| PostgreSQL, reachable directly (no transaction-mode pooler) | The orchestrator. |
| A `kata` RuntimeClass and nodes labelled `tars.io/node-pool: sandboxes`, tainted `tars.io/sandbox` | The default sandbox placement. Clear `sandboxes.runtimeClassName`, `nodeSelector` and `tolerations` to do without. |
| A CNI that enforces `NetworkPolicy` | `sandboxes.networkPolicy.mode: managed`, the default. Without one the policy is written and nothing enforces it. |
| Cilium | `networkPolicies.enabled`. |
| agent-sandbox's sandbox router | `views.enabled`. |
| A StorageClass | Pools with `persistence.enabled` (hibernation). |

## Install

From the OCI registry (GHCR):

```sh
helm install tars oci://ghcr.io/b0bby31/charts/tars \
  --version 0.2.0 \
  --namespace agent-orchestrator --create-namespace \
  --set auth.apiToken="$TARS_API_TOKEN" \
  --set auth.databaseUrl="$DATABASE_URL" \
  --set sandboxes.brainCredentials.env.ANTHROPIC_API_KEY="$ANTHROPIC_API_KEY"
```

Or from a local checkout:

```sh
helm install tars ./charts/tars \
  --namespace agent-orchestrator --create-namespace \
  --set auth.apiToken="$TARS_API_TOKEN" \
  --set auth.databaseUrl="$DATABASE_URL" \
  --set sandboxes.brainCredentials.env.ANTHROPIC_API_KEY="$ANTHROPIC_API_KEY"
```

> Newly created GHCR packages default to **private** until changed to public in GitHub Packages settings. While private, authenticate with `helm registry login ghcr.io` (or set `spec.secretRef` on a Flux `OCIRepository`).

Secrets can be yours instead: `auth.existingSecret`, `sandboxes.brainCredentials.existingSecret`, `artifacts.existingSecret`, `views.signingKey.existingSecret`. The keys each must hold are in `values.yaml`.

Helm creates the release namespace without Pod Security labels; the chart's pods meet `restricted`, so label it if you enforce that. The sandbox namespace is created with them.

### Flux

To pull the chart with Flux, define an `OCIRepository` and reference it from a `HelmRelease`:

```yaml
apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata:
  name: tars
  namespace: agent-orchestrator
spec:
  interval: 1h
  url: oci://ghcr.io/b0bby31/charts/tars
  ref:
    semver: ">=0.2.0"
  layerSelector:
    mediaType: application/vnd.cncf.helm.chart.content.v1.tar+gzip
    operation: copy
---
apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: tars
  namespace: agent-orchestrator
spec:
  interval: 30m
  chartRef:
    kind: OCIRepository
    name: tars
  values:
    auth:
      existingSecret: tars-orchestrator-secrets
```

## What the values control

| Values | Result |
| --- | --- |
| `image.tag` | The tag of every TARS image, such as a preview build: `--set image.tag=pr-21`. |
| `workspaces.items` | The repositories sessions may work in. The orchestrator's Role is limited to the token Secrets they name, and a change restarts the orchestrator, which reads the list at start. |
| `sandboxes.pools.<key>` | One `SandboxTemplate` and `SandboxWarmPool` named `tars-session-<key>`. `worker`, `readonly` and `lead` are on; `desktop`, `resumable` and `agy` are off. |
| `profiles.<name>` | One `AgentProfile`, on the pool it names. The chart fills in what must agree with the pool: harness, Brain image, Hands, hibernation and views; on a pool whose harness is not `claude` it leaves out `brain.sessionMeta.claudeCode`. Set a profile to `null` to drop it. |
| `artifacts` | The S3-compatible bucket. Without one the artifacts capability is off. |
| `views` | The stream proxy and the keys viewer tokens are signed with. |
| `sandboxes.networkPolicy.mode` | `managed` (default): agent-sandbox keeps one `NetworkPolicy` per pool with the chart's rules: cluster DNS, the orchestrator, the internet over TLS, and the sandbox router when views are on. `unmanaged`: it writes none. Every `SandboxTemplate` says which, because agent-sandbox's own default blocks the orchestrator and cluster DNS. |
| `networkPolicies` | `CiliumNetworkPolicy` objects for the orchestrator, the stream proxy and the sandboxes, including the way to the artifact store (`networkPolicies.artifactStore`). With these, `sandboxes.networkPolicy.mode: unmanaged` leaves the sandboxes to Cilium alone. With neither, nothing here restricts the network. |
| `orchestrator.shutdownDelaySeconds` | How long a replica told to stop serves on, not ready, before it closes anything. |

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
    # The fixture is served over git://, inside the cluster.
    extraEgress:
      - to:
          - namespaceSelector:
              matchLabels:
                kubernetes.io/metadata.name: example
        ports:
          - protocol: TCP
            port: 9418
```

## Upgrading from 0.1

- `sandboxes.networkPolicy.managed` became `sandboxes.networkPolicy.mode`, and the default went from no policy to `managed`. The old key still works: `true` is `managed`, `false` is `unmanaged`.
- `networkPolicies.apiClientNamespaces` is empty by default: name your ingress controller's namespace.
- The orchestrator no longer reads `SkillPack` objects or lists pods, and its Role says so.

## CRDs

`crds/` holds `AgentProfile` and `SkillPack`. Helm installs them with the first install and never updates them: after a chart upgrade that changes them, run `kubectl apply -f charts/tars/crds/`. They are copies of `deploy/crds/`, which a test keeps the same.
