package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/harness"
)

// ResolveConfig configures runtime harness selection and on-claim fetching
// from the orchestrator's internal port.
type ResolveConfig struct {
	CredentialURL string
	BundleURL     string
	Token         func() (string, error)
	Stage         harness.StageConfig
	Client        *http.Client
	Timeout       time.Duration
}

// ResolveWith returns a Runner.Resolve function that fetches the session's
// credential and bundle (retrying transient 503 responses) and stages the
// harness named by start.Harness.
func ResolveWith(cfg ResolveConfig) func(ctx context.Context, start Start) ([]string, []string, error) {
	return func(ctx context.Context, start Start) ([]string, []string, error) {
		if start.Harness == "" {
			return nil, nil, errors.New("start frame did not name a harness")
		}
		if !harness.Supported(start.Harness) {
			return nil, nil, fmt.Errorf("unsupported harness %q", start.Harness)
		}
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = 2 * time.Minute
		}
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		client := cfg.Client
		if client == nil {
			client = &http.Client{Timeout: 30 * time.Second}
		}

		var cred *harness.Credential
		if cfg.CredentialURL != "" {
			var got harness.Credential
			if err := fetchInternalJSON(ctx, client, cfg.CredentialURL, cfg.Token, &got); err != nil {
				return nil, nil, fmt.Errorf("fetch harness credential: %w", err)
			}
			cred = &got
		}
		var bundle *harness.SessionBundle
		if cfg.BundleURL != "" {
			var got harness.SessionBundle
			if err := fetchInternalJSON(ctx, client, cfg.BundleURL, cfg.Token, &got); err != nil {
				return nil, nil, fmt.Errorf("fetch session bundle: %w", err)
			}
			bundle = &got
		}
		launch, err := harness.Stage(start.Harness, cred, bundle, cfg.Stage)
		if err != nil {
			return nil, nil, err
		}
		return launch.Command, launch.Env, nil
	}
}

func fetchInternalJSON(ctx context.Context, client *http.Client, targetURL string, tokenFn func() (string, error), dst any) error {
	const maxAttempts = 20
	for attempt := 0; attempt < maxAttempts; attempt++ {
		tok := ""
		if tokenFn != nil {
			var err error
			tok, err = tokenFn()
			if err != nil {
				return fmt.Errorf("read attach credential: %w", err)
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, nil)
		if err != nil {
			return err
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		req.Header.Set("Accept", "application/json")
		res, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if attempt == maxAttempts-1 {
				return err
			}
			if err := sleepCtx(ctx, 500*time.Millisecond); err != nil {
				return err
			}
			continue
		}
		body, readErr := io.ReadAll(io.LimitReader(res.Body, harness.MaxTarExtractBytes+harness.MaxSkillBytes))
		res.Body.Close()
		if res.StatusCode == http.StatusServiceUnavailable {
			wait := retryAfter(res.Header.Get("Retry-After"))
			if attempt == maxAttempts-1 {
				return fmt.Errorf("status 503: %s", strings.TrimSpace(string(body)))
			}
			if err := sleepCtx(ctx, wait); err != nil {
				return err
			}
			continue
		}
		if res.StatusCode/100 != 2 {
			// Never include raw bodies on credential errors in case anything
			// unexpected came back.
			return fmt.Errorf("status %d", res.StatusCode)
		}
		if readErr != nil {
			return readErr
		}
		if err := json.Unmarshal(body, dst); err != nil {
			return fmt.Errorf("decode response: %w", err)
		}
		return nil
	}
	return errors.New("exhausted retries")
}

func retryAfter(header string) time.Duration {
	if s := strings.TrimSpace(header); s != "" {
		if secs, err := strconv.Atoi(s); err == nil && secs >= 0 {
			return min(time.Duration(secs)*time.Second, 10*time.Second)
		}
	}
	return 500 * time.Millisecond
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
