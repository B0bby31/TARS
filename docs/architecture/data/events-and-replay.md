# Events and Replay

How TARS meets [api-spec.md §5](../../api/api-spec.md): ordered sequence numbers, replay from any cursor, and a hand-off to live with nothing missed or repeated.

**Today:** tasks expose a raw log stream only.

## One log

Every AG-UI event is written to `session_events` before any client sees it. Both client bindings read that log, so frames carry the same `id: <seq>` on either:

| Binding | Reads |
| --- | --- |
| `POST /v1/sessions` with `Accept: text/event-stream` | From the new run's `startSeq` to its terminal event, or until the run is over if retention has removed that event. `RUN_STARTED.input` is stripped on the way out; the stored row keeps it. An idempotent replay of a finished run whose events have been pruned is `410 CURSOR_EXPIRED`. |
| `GET /v1/sessions/{sessionId}/events` | From a cursor, across runs, until the client disconnects. |

## Sequence numbers

They must be allocated **in commit order**. A session has several writers (the replica translating ACP, a replica cancelling a queued run, the reaper), and a plain PostgreSQL sequence lets a lower number commit after a higher one, which a reader that has moved on never sees.

- Per-session `seq`: increment `sessions.next_seq` on the locked session row, in the transaction that inserts.
- `fleetSeq`: increment the single `fleet_counter` row, likewise.

Only then is `MAX(seq)` a safe watermark, which is what makes `fleetSeq` in list responses usable as a cursor. Fleet-visible changes across sessions serialise briefly on one row; they are status changes, not tokens.

**Batching.** The translator coalesces what arrives for a session within a few tens of milliseconds into one transaction. This cuts commits by an order of magnitude at no visible delay.

## Replay to live

1. If `afterSeq > 0 && afterSeq < prunedThroughSeq`, fail with `410 CURSOR_EXPIRED` before opening the stream.
2. Subscribe to the session's wake-ups, buffering.
3. Send `session_events` where `seq > afterSeq`, tracking `last_sent_seq`.
4. Drain the buffer, skipping anything at or below `last_sent_seq`.
5. On each further wake-up, read and send new rows.

Subscribing before replaying closes the gap between steps 3 and 5.

## Wake-ups (`LISTEN/NOTIFY`)

A notification means "look again" and nothing more.

- It carries only `(sessionId, seq)`; payloads are capped near 8 KB.
- **It is sent outside the write transaction.** A transaction that issues `NOTIFY` takes a database-wide lock at commit, which would serialise every event commit. Instead a replica hands the hint to one notifier connection after its batch commits; that connection coalesces and sends.
- A replica wakes its own client streams directly after commit, without the round trip.
- Notifications are lost while a listener is disconnected, so listeners re-query on reconnect and poll slowly as a backstop. A listener reconnects with a backoff from 1 s to 30 s.
- Each replica holds two dedicated connections, one for `LISTEN` and one for the admission lock; neither can go through a transaction-mode pooler.

A broker could replace this later without touching the log.

## Cold attach and compaction

A connection with no cursor replays from the earliest retained run, then goes live.

- If the first run has not started, the stream stays open with keepalives.
- With `?compact=true` (the default here), completed deltas are merged on the fly into frames stamped with the highest sequence they cover. Stored rows are never rewritten.
- Only **adjacent** deltas of one message or tool call are merged. A frame with id `N` then still means everything up to `N` was delivered, so a client may resume from any frame it received.
- A resume with a cursor is never compacted.
- `RUN_STARTED.input.messages` is stored trimmed to the messages that run introduced.

## Fleet feed

`GET /v1/events` follows `fleet_events` the same way, except that with no cursor it starts at the head. Clients list first, read `fleetSeq` from that snapshot, and subscribe from it. Fleet events are written in the transaction of the change they describe. A stream whose cursor falls behind retention ends, also when nothing new is written; the client reconnects, gets `410 CURSOR_EXPIRED` and lists again.

## Stream hygiene

- `Accept` is read with its q-values: a stream is served when `text/event-stream` is named, not weighted `q=0`, and weighted no lower than the other representation.
- `Cache-Control: no-cache`, `X-Accel-Buffering: no`, LF endings, periodic keepalives.
- Every run gets a terminal event, so every `POST` stream ends with one.
- A client whose send buffer stays full is dropped; it reconnects with `Last-Event-ID` and loses nothing.
