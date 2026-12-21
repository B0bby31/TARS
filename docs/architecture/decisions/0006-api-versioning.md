# 0006: The API version is independent of binary versions

## Context

Four things have versions: the API major (`/v1`), the specification revision (`openapi.yaml` `info.version`), each backend build, and the internal protocols.

## Decision

They move independently.

| Version | Changes when |
| --- | --- |
| API major (`/v1`) | A breaking change to the contract. |
| Specification revision | Any additive change to the contract. |
| Orchestrator build (`capabilities.version`) | Every release. |
| Relay envelope | The internal protocol changes. |

## Consequences

- A release implements a specification revision; it does not define one.
- Clients feature-detect through capability flags, not version numbers.
- Exposing the specification revision in the capabilities response is deferred to a later revision.
