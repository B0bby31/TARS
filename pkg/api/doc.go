// Package api holds the REST wire types of the v1 API, generated from
// docs/api/openapi.yaml. AG-UI values inside them come from package agui.
package api

// Error codes of the error envelope (api-spec.md §2.6).
const (
	CodeInvalidInput          = "INVALID_INPUT"
	CodeUnauthenticated       = "UNAUTHENTICATED"
	CodeForbidden             = "FORBIDDEN"
	CodeNotFound              = "NOT_FOUND"
	CodeSessionClosed         = "SESSION_CLOSED"
	CodeRunAlreadyActive      = "RUN_ALREADY_ACTIVE"
	CodeRunNotActive          = "RUN_NOT_ACTIVE"
	CodeRunIDConflict         = "RUN_ID_CONFLICT"
	CodeHistoryMismatch       = "HISTORY_MISMATCH"
	CodeIdempotencyConflict   = "IDEMPOTENCY_CONFLICT"
	CodeInterruptExpired      = "INTERRUPT_EXPIRED"
	CodeCursorExpired         = "CURSOR_EXPIRED"
	CodeProfileNotRunnable    = "PROFILE_NOT_RUNNABLE"
	CodeHarnessNotAuthenticated = "HARNESS_NOT_AUTHENTICATED"
	CodeConcurrencyLimit      = "CONCURRENCY_LIMIT"
	CodeCapabilityUnsupported = "CAPABILITY_UNSUPPORTED"
	CodeInternalError         = "INTERNAL_ERROR"
)

// Run error codes defined by the API (api-spec.md §3.4).
const (
	RunErrorTimeout        = "RUN_TIMEOUT"
	RunErrorSessionExpired = "SESSION_EXPIRED"
)

// Fleet event types (api-spec.md §4.1).
const (
	FleetSessionUpdated    = "session.updated"
	FleetRunUpdated        = "run.updated"
	FleetInterruptCreated  = "interrupt.created"
	FleetInterruptResolved = "interrupt.resolved"
	FleetViewUpdated       = "view.updated"
	FleetArtifactCreated   = "artifact.created"
)
