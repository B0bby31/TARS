# Trust Boundaries

TARS assumes the agent can be prompt-injected and that any code it runs may be hostile. Neither should reach the control plane, another session, or (short of a kernel exploit) the model credentials.

## Who is trusted

| Component | Trust |
| --- | --- |
| `tars-orchestrator` | Trusted. Holds cluster and database access. |
| `tars-brain-runner` | Trusted code in untrusted company: it shares a container with the harness. |
| Harness and model output | **Untrusted.** |
| Hands and everything it runs | **Untrusted.** |
| `tars-stream-proxy` | Trusted code that holds nothing. |
| `tars-harness-broker` *(planned)* | Trusted with transient login/probe credentials only; holds no DB, K8s, workspace, or signing-key access. Runs untrusted harness binaries in isolated temp dirs. |
| API clients | Authenticated; not trusted with infrastructure fields. |

Two rules follow:

- **The orchestrator treats everything a sandbox sends as data.** It offers the harness no file or terminal capabilities.
- **Nothing from an API client reaches infrastructure fields.** Working directory, MCP servers, images and object names come from profiles and configuration.

## Layers of isolation

| Boundary | Mechanism | Protects |
| --- | --- | --- |
| Session ↔ node, session ↔ session | Kata VM per sandbox; dedicated node pool | The cluster and other sessions from a compromised session. |
| Sandbox ↔ control plane | Network policy; no route from orchestrator to sandbox | The orchestrator, database and signing keys. |
| Brain ↔ Hands | Container boundary inside the pod | Model credentials from repository code. |

A hypervisor-level escape is out of scope. The dedicated node pool limits what one would find.

## Brain and Hands in one pod

The container boundary separates filesystems, Secrets, processes and users. The pod shares the workspace, the network namespace and the guest kernel ([ADR 0003](../decisions/0003-session-sandbox.md)). Consequences:

- **Network policy cannot tell the two apart.** Code in Hands can reach the orchestrator's attach port, so the [attach credential](./credentials.md#attach-credential) is the control.
- **The Brain listens on nothing,** since Hands shares its `localhost`.
- **A guest-kernel exploit crosses the boundary** and yields the model credential and attach credential. Accepted, provided the credential is low-value and rotatable and the guest kernel is kept patched.
- **The workspace is a channel.** The one attack that follows is the [symlink path](./credentials.md#the-symlink-path).

The model credential Secret currently lives in `agent-sandboxes`, and any pod spec there can mount it. Who may change sandbox templates is therefore who may reach it. In the target design ([ADR 0019](../decisions/0019-harness-agnostic-profiles-and-runner.md)), model credentials move to `agent-orchestrator` and are issued per claimed pod via `/internal/harness-credential`, matching repository tokens. Repository tokens are kept in `agent-orchestrator` and handed out [per session](./credentials.md#repository-token).

## What is not protected

- **Repository exfiltration.** Hands has a repository token and internet egress ([open question](../open-questions.md#3-sandbox-egress)).
- **Model credentials from the harness itself.** It must hold them to work.
- **Prompt injection.** The design limits its consequences, not its occurrence.

## Network policy

**Today** `deploy/networkpolicies/network-policies.yaml` has the orchestrator, default-deny and session sandbox rows below, including the API port for sandboxes that delegate. They are reviewed by hand and enforced on no cluster yet: kind has no Cilium. The stream proxy's rows are in `deploy/views/views.yaml`, equally unenforced. Without Cilium, agent-sandbox's own policy per pool carries the sandbox rows ([ADR 0018](../decisions/0018-sandbox-network-policy-management.md)). Target:

| Pods | Ingress | Egress |
| --- | --- | --- |
| `tars-orchestrator` | Public port `8080`: host, Meta-Orchestrator sandboxes, and whatever fronts the API, by a rule the operator adds. Internal port `8081`: all session sandboxes. | Kubernetes API, PostgreSQL, DNS, the artifact store. **Nothing towards sandboxes.** |
| Session sandbox | The node on Hands' port `8000`, for its readiness probe; with live views, `sandbox-router` on the view port `8001`. | DNS, `world:443`, orchestrator `8081`, and the object store when it is in the cluster (`networkPolicies.artifactStore` in the chart; no rule in `deploy/`). |
| Meta-Orchestrator sandbox | As above. | As above, plus orchestrator `8080` for `/mcp`. |
| `tars-stream-proxy` | Ingress controller. | `sandbox-router`, DNS. |
| `tars-harness-broker` *(planned)* | `tars-orchestrator` on internal port `8083`. | DNS, `world:443` (model providers & OAuth). **Nothing towards DB, K8s API, or sandboxes.** |
| Anything else in `agent-sandboxes` | Denied. | Denied. |

The default deny means a mislabelled pod gets no access instead of unrestricted access.
