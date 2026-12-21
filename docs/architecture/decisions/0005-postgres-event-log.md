# 0005: PostgreSQL is the event log and the coordination layer

## Context

The contract requires ordered, replayable event streams and a stateless, multi-replica backend. PostgreSQL is already deployed. The alternative is adding a broker (NATS, Kafka, Redis streams).

## Decision

Events are appended to PostgreSQL before being sent. Replicas coordinate through tables (`session_commands`) and are woken by `LISTEN/NOTIFY`. No broker.

## Consequences

- One system to operate, and events commit atomically with the state they describe.
- Sequence numbers come from counter rows under lock, not PostgreSQL sequences, so they follow commit order.
- `NOTIFY` is a hint only, sent from one dedicated connection outside write transactions, because `NOTIFY` inside a transaction takes a database-wide lock at commit.
- Token-level event volume lands in PostgreSQL. Writes are batched and retention bounds the log; a broker can replace the wake-up path later without changing the log.
