package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/b0bby31/tars/internal/mcpserver"
	"github.com/b0bby31/tars/internal/store"
)

var branchPrefixRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]*$`)

// TaskService defines the orchestrator operations required by the HTTP server.
type TaskService interface {
	SubmitTask(ctx context.Context, req SubmitTaskRequest) (*store.Task, error)
	GetTask(ctx context.Context, taskID string) (*store.Task, error)
	CancelTask(ctx context.Context, taskID string) (*store.Task, error)
	SnapshotLogs(ctx context.Context, taskID string, tailLines *int64) (string, error)
	FollowLogsSSE(ctx context.Context, taskID string, tailLines *int64, w http.ResponseWriter) error
}

// DBPinger verifies database readiness.
type DBPinger interface {
	Ping(ctx context.Context) error
}

// TaskRequest is the JSON payload accepted by POST /v1/tasks.
type TaskRequest struct {
	Prompt         string  `json:"prompt"`
	BranchPrefix   *string `json:"branch_prefix,omitempty"`
	TimeoutSeconds *int    `json:"timeout_seconds,omitempty"`
	Profile        string  `json:"profile,omitempty"`
	RepoURL        string  `json:"repo_url,omitempty"`
}

func validateTaskRequest(req *TaskRequest) (string, error) {
	if strings.TrimSpace(req.Prompt) == "" {
		return "", errors.New("prompt must not be empty or whitespace")
	}

	branchPrefix := "feat"
	if req.BranchPrefix != nil {
		branchPrefix = *req.BranchPrefix
		if !branchPrefixRE.MatchString(branchPrefix) ||
			strings.Contains(branchPrefix, "..") ||
			strings.HasSuffix(branchPrefix, "/") ||
			strings.Contains(branchPrefix, "//") {
			return "", errors.New("branch_prefix must start with an alphanumeric character and must not contain '..', '//', or a trailing '/'")
		}
	}

	if req.TimeoutSeconds != nil {
		if *req.TimeoutSeconds < 30 || *req.TimeoutSeconds > 7200 {
			return "", errors.New("timeout_seconds must be between 30 and 7200")
		}
	}

	profile := strings.TrimSpace(req.Profile)
	if profile != "" && profile != "default" {
		return "", fmt.Errorf("unknown profile %q (only \"default\" is supported until Milestone 2 CRDs)", profile)
	}
	if strings.TrimSpace(req.RepoURL) != "" {
		return "", errors.New("repo_url override is not supported until Milestone 5")
	}

	return branchPrefix, nil
}

// NewServer constructs the HTTP router for tars-orchestrator.
func NewServer(cfg Config, svc TaskService, dbPinger DBPinger, metrics *Metrics) http.Handler {
	if metrics == nil {
		metrics = NewMetrics()
	}

	rootMux := http.NewServeMux()
	rootMux.HandleFunc("GET /healthz", mcpserver.HealthzHandler)
	rootMux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		info, err := os.Stat(cfg.PolicyFile)
		if err != nil || !info.Mode().IsRegular() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"detail": fmt.Sprintf("Policy file missing: %s", cfg.PolicyFile),
			})
			return
		}
		if dbPinger == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"detail": "Database store unavailable",
			})
			return
		}
		if err := dbPinger.Ping(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"detail": fmt.Sprintf("Database unreachable: %v", err),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	rootMux.Handle("GET /metrics", metrics.Handler())

	apiMux := http.NewServeMux()
	apiMux.HandleFunc("POST /v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		var req TaskRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		if err := dec.Decode(&req); err != nil {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]string{
				"detail": fmt.Sprintf("invalid JSON body: %v", err),
			})
			return
		}

		branchPrefix, err := validateTaskRequest(&req)
		if err != nil {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]string{
				"detail": err.Error(),
			})
			return
		}

		task, err := svc.SubmitTask(r.Context(), SubmitTaskRequest{
			Prompt:         req.Prompt,
			BranchPrefix:   branchPrefix,
			TimeoutSeconds: req.TimeoutSeconds,
			Profile:        req.Profile,
			RepoURL:        req.RepoURL,
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{
				"detail": err.Error(),
			})
			return
		}

		writeJSON(w, http.StatusAccepted, task)
	})

	apiMux.HandleFunc("GET /v1/tasks/{task_id}", func(w http.ResponseWriter, r *http.Request) {
		taskID := r.PathValue("task_id")
		task, err := svc.GetTask(r.Context(), taskID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]string{"detail": "task not found"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"detail": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, task)
	})

	apiMux.HandleFunc("GET /v1/tasks/{task_id}/logs", func(w http.ResponseWriter, r *http.Request) {
		taskID := r.PathValue("task_id")
		q := r.URL.Query()

		var tailLines *int64
		if rawTail := q.Get("tail"); rawTail != "" {
			parsed, err := strconv.ParseInt(rawTail, 10, 64)
			if err != nil || parsed < 0 {
				writeJSON(w, http.StatusUnprocessableEntity, map[string]string{
					"detail": "tail must be a non-negative integer",
				})
				return
			}
			tailLines = &parsed
		}

		follow := false
		if rawFollow := q.Get("follow"); rawFollow != "" {
			parsed, err := strconv.ParseBool(rawFollow)
			if err != nil {
				writeJSON(w, http.StatusUnprocessableEntity, map[string]string{
					"detail": "follow must be a boolean",
				})
				return
			}
			follow = parsed
		}

		if follow {
			if err := svc.FollowLogsSSE(r.Context(), taskID, tailLines, w); err != nil {
				if errors.Is(err, store.ErrNotFound) {
					writeJSON(w, http.StatusNotFound, map[string]string{"detail": "task not found"})
					return
				}
				// If headers were not yet flushed, return 500; otherwise stream ended.
				if w.Header().Get("Content-Type") == "" {
					writeJSON(w, http.StatusInternalServerError, map[string]string{"detail": err.Error()})
				}
			}
			return
		}

		logs, err := svc.SnapshotLogs(r.Context(), taskID, tailLines)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]string{"detail": "task not found"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"detail": err.Error()})
			return
		}

		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(logs))
	})

	apiMux.HandleFunc("POST /v1/tasks/{task_id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		taskID := r.PathValue("task_id")
		task, err := svc.CancelTask(r.Context(), taskID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]string{"detail": "task not found"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"detail": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, task)
	})

	rootMux.Handle("/v1/", BearerAuthMiddleware(cfg.APIToken, apiMux))
	return rootMux
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
