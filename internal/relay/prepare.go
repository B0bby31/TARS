package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// PrepareWith returns a Prepare that hands the session's start to Hands'
// prepare endpoint and waits for the workspace. It asks even when the
// session has no repository: the first request seals the endpoint, so the
// agent cannot use it afterwards.
func PrepareWith(url string) func(ctx context.Context, start Start) error {
	return func(ctx context.Context, start Start) error {
		body, _ := json.Marshal(start)
		// A clone may take minutes; Hands may still be starting.
		ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
		defer cancel()
		client := &http.Client{}
		var last error
		for attempt := 0; attempt < 60; attempt++ {
			if attempt > 0 {
				select {
				case <-ctx.Done():
					return fmt.Errorf("%w (last: %v)", ctx.Err(), last)
				case <-time.After(time.Second):
				}
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
			if err != nil {
				return err
			}
			req.Header.Set("Content-Type", "application/json")
			res, err := client.Do(req)
			if err != nil {
				last = err // not listening yet
				continue
			}
			text, _ := io.ReadAll(io.LimitReader(res.Body, 4<<10))
			res.Body.Close()
			if res.StatusCode/100 == 2 {
				return nil
			}
			return fmt.Errorf("hands answered %d: %s", res.StatusCode, strings.TrimSpace(string(text)))
		}
		return fmt.Errorf("hands never answered: %w", last)
	}
}
