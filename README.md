# TARS

> *Honesty: 90%. Humor: 75%. Root access: 0%.*

**TARS** is a zero-trust, Kubernetes-native orchestration platform for running autonomous AI coding and operations agents at scale.

Clients talk to one API: sessions, runs and [AG-UI](docs/api/ag-ui/) event streams. Each session runs in a sandbox of its own, where the container that holds model credentials (**Brain**) is separate from the one that executes repository code (**Hands**).

## Status

A contract-first rebuild against [`docs/api`](docs/api/api-spec.md). The session API, durable replay, the ACP bridge, the Kubernetes runtime, interrupts, session trees and multi-replica operation are built and tested without a cluster. **Nothing has been run on Kubernetes yet**, and artifacts, live views and hibernation report `501`. The [implementation plan](docs/architecture/implementation-plan.md) and [open questions](docs/architecture/open-questions.md) say exactly what is verified.

## Try it

Needs Go 1.26.

```sh
# In memory, with a scripted agent that echoes.
TARS_API_TOKEN=dev go run ./cmd/tars-orchestrator

curl -N -H 'Authorization: Bearer dev' -H 'Content-Type: application/json' -H 'Accept: text/event-stream' \
  -d '{"threadId":"hello","runId":"run-1","protocolVersion":"1.0","messages":[{"id":"m1","role":"user","content":"hi"}]}' \
  http://localhost:8080/v1/sessions
```

| | |
| --- | --- |
| `make test` | Unit tests. Set `TEST_DATABASE_URL` to include the PostgreSQL and multi-replica tests. |
| `make conformance` | The contract suite against a running server. |
| `make stock-client` | An unmodified `@ag-ui/client` against the in-memory server. |
| `make e2e-up`, `make e2e-smoke` | The [kind environment](docs/e2e-plan.md). |

Set `DATABASE_URL` for PostgreSQL, `TARS_HARNESS_COMMAND` to drive a real ACP harness as local processes, and `TARS_RUNTIME=kubernetes` for sandboxes ([configuration](docs/architecture/operations/deployment.md#orchestrator-configuration)).

## Layout

| | |
| --- | --- |
| [`docs/api/`](docs/api/api-spec.md) | The contract. Authoritative. |
| [`docs/architecture/`](docs/architecture/README.md) | How TARS implements it, and why. |
| `cmd/tars-orchestrator` | The control plane: API, `/mcp`, the engine that drives harnesses. |
| `cmd/tars-brain-runner` | The Brain container's entrypoint: the relay between a harness and the orchestrator. |
| `cmd/tars-hands` | The Hands container: an MCP tool server confined to the workspace. |
| `cmd/tars-skillpack`, `skills/` | Skill packs. |
| `deploy/` | Manifests, applied by Flux. |
| `test/conformance` | The contract as tests. |

## License

Licensed under the [GNU Affero General Public License v3.0](LICENSE).
