package orchestrator

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/store"
)

const maxSSELogLineBytes = 1 << 20 // 1 MiB

// SnapshotLogs returns archived logs for terminal tasks or current pod logs for running tasks.
func (e *Engine) SnapshotLogs(ctx context.Context, taskID string, tailLines *int64) (string, error) {
	task, err := e.store.GetTask(ctx, taskID)
	if err != nil {
		return "", err
	}

	if task.LogsText != nil {
		return tailString(*task.LogsText, tailLines), nil
	}
	if task.Status.IsTerminal() {
		return "", nil
	}
	if task.Status == store.StatusRunning {
		if pod, ok := e.findBrainPod(ctx, taskID); ok {
			logs := e.readPodLogsWithFallback(ctx, pod)
			return tailString(logs, tailLines), nil
		}
	}
	return "", nil
}

// FollowLogsSSE streams task logs as Server-Sent Events until the task reaches a terminal state.
func (e *Engine) FollowLogsSSE(ctx context.Context, taskID string, tailLines *int64, w http.ResponseWriter) error {
	task, err := e.store.GetTask(ctx, taskID)
	if err != nil {
		return err
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		return fmt.Errorf("response writer does not support streaming")
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	if task.Status.IsTerminal() {
		if task.LogsText != nil && *task.LogsText != "" {
			writeSSELines(w, flusher, tailString(*task.LogsText, tailLines))
		}
		writeSSEDone(w, flusher, task.TaskID, task.Status)
		return nil
	}

	streamed := false
	linesSent := 0
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for !streamed {
		current, err := e.store.GetTask(ctx, taskID)
		if err != nil {
			return err
		}
		if current.Status.IsTerminal() {
			if current.LogsText != nil && *current.LogsText != "" {
				writeSSELines(w, flusher, tailString(*current.LogsText, tailLines))
			}
			writeSSEDone(w, flusher, current.TaskID, current.Status)
			return nil
		}

		// Only follow the primary 'agy' container; do not fall back to 'seed-home'
		// while the pod is initializing, or the stream would close before agy starts.
		if current.Status == store.StatusRunning {
			if pod, found := e.findBrainPod(ctx, taskID); found {
				stream, streamErr := e.streamPodLogs(ctx, e.cfg.OrchestratorNamespace, pod.Name, "agy", tailLines, true)
				if streamErr == nil {
					streamed = true
					var pumpErr error
					linesSent, pumpErr = pumpSSEStream(w, flusher, stream)
					_ = stream.Close()
					if pumpErr != nil && ctx.Err() != nil {
						return ctx.Err()
					}
					break
				}
			}
		}

		_, _ = io.WriteString(w, ": keepalive\n\n")
		flusher.Flush()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}

	// Signal the background reconciler and inspect this task specifically while
	// waiting for terminal state persistence.
	e.triggerReconcile()
	for {
		current, err := e.store.GetTask(ctx, taskID)
		if err != nil {
			return err
		}
		if current.Status.IsTerminal() {
			if linesSent == 0 && current.LogsText != nil && *current.LogsText != "" {
				writeSSELines(w, flusher, tailString(*current.LogsText, tailLines))
			}
			writeSSEDone(w, flusher, current.TaskID, current.Status)
			return nil
		}

		reconcileCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = e.reconcileRunningTask(reconcileCtx, current)
		cancel()

		current, err = e.store.GetTask(ctx, taskID)
		if err != nil {
			return err
		}
		if current.Status.IsTerminal() {
			if linesSent == 0 && current.LogsText != nil && *current.LogsText != "" {
				writeSSELines(w, flusher, tailString(*current.LogsText, tailLines))
			}
			writeSSEDone(w, flusher, current.TaskID, current.Status)
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func pumpSSEStream(w io.Writer, flusher http.Flusher, r io.Reader) (int, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), maxSSELogLineBytes)
	linesSent := 0
	for scanner.Scan() {
		writeSSEEvent(w, "log", scanner.Text())
		flusher.Flush()
		linesSent++
	}
	return linesSent, scanner.Err()
}

func writeSSELines(w io.Writer, flusher http.Flusher, text string) {
	normalized := strings.TrimSuffix(text, "\n")
	if normalized == "" {
		return
	}
	for _, line := range strings.Split(normalized, "\n") {
		writeSSEEvent(w, "log", line)
	}
	flusher.Flush()
}

func writeSSEDone(w io.Writer, flusher http.Flusher, taskID string, status store.TaskStatus) {
	payload, _ := json.Marshal(map[string]any{
		"task_id": taskID,
		"status":  status,
	})
	writeSSEEvent(w, "done", string(payload))
	flusher.Flush()
}

func writeSSEEvent(w io.Writer, event, data string) {
	_, _ = fmt.Fprintf(w, "event: %s\n", event)
	for _, line := range strings.Split(data, "\n") {
		_, _ = fmt.Fprintf(w, "data: %s\n", line)
	}
	_, _ = io.WriteString(w, "\n")
}

func tailString(text string, tailLines *int64) string {
	if tailLines == nil {
		return text
	}
	n := *tailLines
	if n <= 0 {
		return ""
	}
	hasTrailingNewline := strings.HasSuffix(text, "\n")
	trimmed := strings.TrimSuffix(text, "\n")
	if trimmed == "" {
		return ""
	}
	lines := strings.Split(trimmed, "\n")
	if int64(len(lines)) > n {
		lines = lines[int64(len(lines))-n:]
	}
	out := strings.Join(lines, "\n")
	if hasTrailingNewline {
		out += "\n"
	}
	return out
}
