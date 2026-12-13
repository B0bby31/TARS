package orchestrator

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"

	"github.com/b0bby31/tars/internal/mcpserver"
)

var branchPrefixRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]*$`)

// TaskRequest is the JSON payload accepted by POST /tasks.
type TaskRequest struct {
	Prompt         string  `json:"prompt"`
	BranchPrefix   *string `json:"branch_prefix,omitempty"`
	TimeoutSeconds *int    `json:"timeout_seconds,omitempty"`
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

	return branchPrefix, nil
}

// NewServer constructs the HTTP router for tars-orchestrator.
func NewServer(cfg Config, runner TaskRunner) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", mcpserver.HealthzHandler)

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		info, err := os.Stat(cfg.PolicyFile)
		if err != nil || !info.Mode().IsRegular() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"detail": fmt.Sprintf("Policy file missing: %s", cfg.PolicyFile),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})

	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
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

		result, err := runner.RunTask(r.Context(), req.Prompt, branchPrefix, req.TimeoutSeconds)
		if err != nil {
			if errors.Is(err, ErrTaskTimeout) {
				writeJSON(w, http.StatusGatewayTimeout, map[string]string{
					"detail": err.Error(),
				})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{
				"detail": err.Error(),
			})
			return
		}

		if result.Phase != "Succeeded" {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"detail": result,
			})
			return
		}

		writeJSON(w, http.StatusOK, result)
	})

	return mux
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
