package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	store "github.com/b0bby31/tars/internal/taskstore"
)

const maxSSELogLineBytes = 1 << 20 // 1 MiB chunk limit for extraordinarily long lines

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

// FollowLogsSSE streams task logs as Server-Sent Events until the task reaches a terminal state
// or the server begins shutting down.
func (e *Engine) FollowLogsSSE(ctx context.Context, taskID string, tailLines *int64, w http.ResponseWriter) error {
	task, err := e.store.GetTask(ctx, taskID)
	if err != nil {
		return err
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		return fmt.Errorf("response writer does not support streaming")
	}

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()
	go func() {
		select {
		case <-e.streamStopCh:
			cancelStream()
		case <-streamCtx.Done():
		}
	}()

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

	linesSent := 0
	openedOnce := false
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		current, err := e.store.GetTask(streamCtx, taskID)
		if err != nil {
			return err
		}
		if current.Status.IsTerminal() {
			emitUnsentArchivedLogs(w, flusher, current.LogsText, tailLines, linesSent)
			writeSSEDone(w, flusher, current.TaskID, current.Status)
			return nil
		}

		if current.Status == store.StatusRunning {
			if pod, found := e.findBrainPod(streamCtx, taskID); found {
				// On initial open, honor caller's tailLines. On reconnect when tailLines
				// is nil, request from start and skip already-emitted lines.
				reqTail := tailLines
				skip := 0
				if openedOnce {
					if tailLines == nil {
						skip = linesSent
					} else {
						reqTail = tailLines
						skip = 0
					}
				}
				stream, streamErr := e.streamPodLogs(streamCtx, e.cfg.OrchestratorNamespace, pod.Name, "agy", reqTail, true)
				if streamErr == nil {
					openedOnce = true
					sent, pumpErr := pumpSSEStream(w, flusher, stream, skip)
					_ = stream.Close()
					linesSent += sent
					if streamCtx.Err() != nil {
						return streamCtx.Err()
					}
					// Stream ended (pod exited OR transient stream break/timeout).
					// Trigger/run single-task reconciliation to check if task is now terminal.
					e.triggerReconcile()
					reconcileCtx, cancelReconcile := context.WithTimeout(context.Background(), 10*time.Second)
					_, _ = e.reconcileRunningTask(reconcileCtx, current)
					cancelReconcile()

					after, afterErr := e.store.GetTask(streamCtx, taskID)
					if afterErr == nil && after.Status.IsTerminal() {
						emitUnsentArchivedLogs(w, flusher, after.LogsText, tailLines, linesSent)
						writeSSEDone(w, flusher, after.TaskID, after.Status)
						return nil
					}
					if pumpErr == nil {
						// Brief pause before reconnecting if the task is still Running.
						select {
						case <-streamCtx.Done():
							return streamCtx.Err()
						case <-ticker.C:
						}
						continue
					}
				}
			}
		}

		_, _ = io.WriteString(w, ": keepalive\n\n")
		flusher.Flush()

		select {
		case <-streamCtx.Done():
			return streamCtx.Err()
		case <-ticker.C:
		}
	}
}

func emitUnsentArchivedLogs(
	w io.Writer,
	flusher http.Flusher,
	logsText *string,
	tailLines *int64,
	linesSent int,
) {
	if logsText == nil || *logsText == "" {
		return
	}
	if linesSent == 0 {
		writeSSELines(w, flusher, tailString(*logsText, tailLines))
		return
	}
	if tailLines != nil {
		// With a bounded tail request, avoid replaying overlapping tail windows.
		return
	}
	normalized := strings.TrimSuffix(normalizeNewlines(*logsText), "\n")
	if normalized == "" {
		return
	}
	lines := strings.Split(normalized, "\n")
	if linesSent < len(lines) {
		for _, line := range lines[linesSent:] {
			writeSSEEvent(w, "log", line)
		}
		flusher.Flush()
	}
}

func pumpSSEStream(w io.Writer, flusher http.Flusher, r io.Reader, skipLines int) (int, error) {
	reader := bufio.NewReaderSize(r, 64*1024)
	var lineBuf bytes.Buffer
	lineIdx := 0
	linesSent := 0

	emitLine := func(line string) {
		if lineIdx >= skipLines {
			writeSSEEvent(w, "log", line)
			flusher.Flush()
			linesSent++
		}
		lineIdx++
	}

	for {
		frag, err := reader.ReadSlice('\n')
		if len(frag) > 0 {
			lineBuf.Write(frag)
		}

		if errors.Is(err, bufio.ErrBufferFull) {
			if lineBuf.Len() >= maxSSELogLineBytes {
				emitLine(lineBuf.String())
				lineBuf.Reset()
			}
			continue
		}

		if lineBuf.Len() > 0 || err == nil {
			line := strings.TrimSuffix(lineBuf.String(), "\n")
			line = strings.TrimSuffix(line, "\r")
			emitLine(line)
			lineBuf.Reset()
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				return linesSent, nil
			}
			return linesSent, err
		}
	}
}

func writeSSELines(w io.Writer, flusher http.Flusher, text string) {
	normalized := strings.TrimSuffix(normalizeNewlines(text), "\n")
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
	for _, line := range strings.Split(normalizeNewlines(data), "\n") {
		_, _ = fmt.Fprintf(w, "data: %s\n", line)
	}
	_, _ = io.WriteString(w, "\n")
}

func normalizeNewlines(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	return strings.ReplaceAll(s, "\r", "\n")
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
