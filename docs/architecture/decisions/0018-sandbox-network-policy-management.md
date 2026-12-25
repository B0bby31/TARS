# 0018: Every sandbox template says who manages its network policy

## Context

agent-sandbox v1.0.14 reads `networkPolicyManagement` from a `SandboxTemplate` and defaults it to `Managed`. Managed with no `networkPolicy` on the template, it writes a policy that blocks private address ranges and sets the pods' `dnsPolicy` to `None` with public resolvers. A sandbox then can neither resolve nor reach the orchestrator. This was seen on a cluster install on 2026-12-24: sessions hung until the policy was set.

Some clusters have Cilium, where TARS's own policies govern sandboxes; others have only a CNI that enforces `NetworkPolicy`, or none that does.

## Decision

- **Every `SandboxTemplate` states `networkPolicyManagement`.** None leaves the choice to agent-sandbox.
- **`deploy/` says `Unmanaged`.** The `CiliumNetworkPolicy` objects in `deploy/networkpolicies/` govern the sandboxes. The kind overlay, which has no Cilium, patches the templates to `Managed` with rules of its own.
- **The chart defaults to `managed`** (`sandboxes.networkPolicy.mode`) and writes the rules: out to cluster DNS, the orchestrator's internal port (and the API's, for pools with `controlPlane`) and, with `internet`, public addresses on 443; in from the sandbox router on the view port, for pools with views. `extraEgress` and `extraIngress` add to them.
- **`unmanaged` in the chart writes no policy.** It is for clusters where the chart's Cilium policies (`networkPolicies.enabled`) or the operator's own govern the sandboxes.

## Consequences

- A chart install restricts sandboxes without Cilium, provided the CNI enforces `NetworkPolicy`. Where it does not, the policy is written and nothing enforces it.
- The sandbox rules exist in two forms, agent-sandbox's and Cilium's. A change to what a sandbox may reach is made in both.
- The managed rules open public addresses only. An artifact store or a git server inside the cluster needs `extraEgress`.
- The chart's 0.1 key `sandboxes.networkPolicy.managed` is still read.
