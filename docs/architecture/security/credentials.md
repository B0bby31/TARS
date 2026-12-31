# Credentials

Every credential, who holds it, and what it can do.

| Credential | Held by | Scope | Lifetime |
| --- | --- | --- | --- |
| API bearer token | API clients | The public API. | Until rotated. |
| Model OAuth bundle or API key | `agent-orchestrator` Secrets *(target)*; `brain` containers *(after claim)* | The model provider account. Should carry a spend limit. | Until rotated. |
| Broker internal auth token | `tars-orchestrator` and `tars-harness-broker` *(planned)* | Internal HTTP API on `tars-harness-broker` (`:8083`). | Until rotated. |
| Repository token | The `hands` container of a session on that workspace | One repository, fine-grained. | Until rotated. |
| Pod identity tokens | A sandbox's relay, and its Hands | Attach as that pod; fetch that session's repository token. | Short; rotated by the kubelet. |
| `/mcp` token | A Meta-Orchestrator's harness | `/mcp`, as that parent session. | The session. |
| Viewer token | The requesting client | One view, view-only. | Minutes. |
| Viewer signing key | Orchestrator (private), stream proxy (public) | Signs viewer tokens. | Rotated with overlap. |
| Artifact presigned URL | The requesting client (download), or a session's Hands (upload) | One object, one operation. | Minutes. |
| Object storage credentials | Orchestrator | Presigning for the artifact bucket. | Until rotated. |

## Rules

Tokens never appear in a URL, an event, a database row (hashes only), a log, or `forwardedProps`. Token responses carry `Cache-Control: no-store`.

## Attach credential

A sandbox's relay proves which pod it is; the orchestrator derives the session from that.

- The `brain` container mounts a projected service account token with an audience specific to the attach endpoint. The account has no permissions. The token in `hands` has a different audience and is refused here.
- The orchestrator validates it with a Kubernetes token review: a token of the sandboxes' service account, bound to a pod that still exists under the UID the token names. It then maps the pod to the `Sandbox` that controls it, to its claim, to the session.
- `503` with `Retry-After` means the identity could not be checked just now, and the relay attaches again; `401` and `403` are final.
- Assume the harness can read it. It is valid for one pod and one endpoint, expires quickly, and lets its holder impersonate only the relay of a session it already controls.

Because Brain and Hands share a network identity, this is the only thing separating the relay from repository code calling the attach port. Fallback if pod-bound validation does not work out: a per-session Secret and a cold start per session.

## Repository token

One token per workspace, stored as Secrets in `agent-orchestrator` and never mounted in a sandbox, so a warm pod holds none.

- After the claim, Hands calls an endpoint on the orchestrator's internal port with its own pod identity token.
- The orchestrator validates the token (its audience is Hands' own, so the Brain's token is refused), maps pod → sandbox → claim → session → workspace and returns that workspace's token, once for each pod the session's sandbox runs in: a second time only to the pod a suspended sandbox comes back as, told apart by its UID, when the pod that had the token is gone. While that pod is still terminating, or when the identity or the session could not be looked up just now, the answer is `503` with `Retry-After`, and Hands asks again; `401` and `403` are final. The issue is recorded before the token is sent, and only if no other replica recorded one meanwhile.
- A sandbox can therefore obtain only the token of the workspace its session was created for, and an unclaimed sandbox obtains nothing.

The orchestrator gains read access to those Secrets. Minting short-lived tokens instead (a GitHub App) would fit the same endpoint later.

## `/mcp` token

An opaque value minted per Meta-Orchestrator session, 256 random bits behind the session's id, and sent in ACP `session/new`. Only its SHA-256 is stored, on the session row; a new attach replaces it and the end of the session clears it. See [control-plane MCP](../protocols/control-plane-mcp.md#authentication).

## Viewer token

A JWT signed with Ed25519, so the stream proxy verifies it without calling the orchestrator. Claims: view, session, sandbox, kind, audience, expiry (five minutes; `TARS_VIEW_TOKEN_TTL_SECONDS`). Sent in `Sec-WebSocket-Protocol`, never a query string; a token in a query string is ignored. Generate the key with `openssl genpkey -algorithm ed25519`; the proxy's ConfigMap takes `openssl pkey -pubout`.

## Model credentials

**Today:** `seed-home` copies `agy` credentials from a Secret in `agent-sandboxes` into an `emptyDir` `$HOME`, and Claude credentials are injected into the `brain` container's environment from a Secret in `agent-sandboxes`.

**Target ([ADR 0019](../decisions/0019-harness-agnostic-profiles-and-runner.md), [ADR 0020](../decisions/0020-harness-broker-auth-and-models.md)):** model credentials are stored exclusively as Kubernetes Secrets in `agent-orchestrator` (`tars-harness-cred-<harness>`). Zero model Secrets live in `agent-sandboxes`. Warm pods hold no credentials; after claim, `tars-brain-runner` fetches *only* its session's chosen harness credential from `/internal/harness-credential` on `:8081`, authenticated with its pod-bound `tars-attach` token and issued once per pod UID (mirroring the [repository token](#repository-token)). `tars-harness-broker` receives credentials transiently only to validate logins or probe models and persists nothing. They never touch a persistent volume.

### The symlink path

Hands writes the workspace; the Brain reads it. Code in Hands can plant a symlink pointing at the Brain's credential file, and a harness that follows it hands the content to the model, which can be told to write it back through a tool call.

- **Required:** the harness confines reads to the resolved workspace path. Tested per harness before it is enabled. On paper Claude does, and `agy` is undocumented ([open question 1](../open-questions.md#1-harness-verification)).
- **Preferred:** file-based credentials over environment variables, which stay readable at `/proc/self/environ`.

Two stronger measures, neither designed yet:

- **Short-lived tokens only.** The runner keeps the long-lived credential in memory, refreshes it, and gives the harness only an access token.
- **Credential outside the pod,** injected by a proxy. This would also remove the guest-kernel exposure. It cannot be a `localhost` proxy, which Hands shares.

## Rotation

| Credential | Procedure |
| --- | --- |
| API token | Replace the Secret, restart the orchestrator. |
| Model credentials | Replace the Secret. New sandboxes pick it up; warm pools roll. |
| Repository token | Replace the Secret. New sessions get the new value. |
| Viewer signing key | Publish the new public key to the proxy, switch the signing key, retire the old key after the token lifetime. |
