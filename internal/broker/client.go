package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const defaultClientTimeout = 60 * time.Second

// Client calls tars-harness-broker's internal HTTP endpoints.
type Client struct {
	baseURL    string
	token      string
	httpClient *http.Client
}

// NewClient creates a broker HTTP client targeting baseURL with Bearer token auth.
func NewClient(baseURL, token string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultClientTimeout}
	}
	return &Client{
		baseURL:    strings.TrimRight(baseURL, "/"),
		token:      token,
		httpClient: httpClient,
	}
}

// Validate probes credentials via POST /internal/validate.
func (c *Client) Validate(ctx context.Context, req ValidateRequest) (*ValidateResponse, error) {
	var resp ValidateResponse
	if err := c.post(ctx, PathValidate, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// StartLogin initiates a two-step OAuth login via POST /internal/login/start.
func (c *Client) StartLogin(ctx context.Context, req LoginStartRequest) (*LoginStartResponse, error) {
	var resp LoginStartResponse
	if err := c.post(ctx, PathLoginStart, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// CompleteLogin finishes a pending OAuth login via POST /internal/login/{loginId}/complete.
func (c *Client) CompleteLogin(ctx context.Context, loginID string, req LoginCompleteRequest) (*LoginCompleteResponse, error) {
	path := "/internal/login/" + url.PathEscape(loginID) + "/complete"
	var resp LoginCompleteResponse
	if err := c.post(ctx, path, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ProbeModels discovers models via POST /internal/models.
func (c *Client) ProbeModels(ctx context.Context, req ModelsRequest) (*ModelsResponse, error) {
	var resp ModelsResponse
	if err := c.post(ctx, PathModels, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) post(ctx context.Context, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal broker request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build broker request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("call broker %s: %w", path, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxRequestBodyBytes))
	if err != nil {
		return fmt.Errorf("read broker response %s: %w", path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var er ErrorResponse
		if json.Unmarshal(respBody, &er) == nil && (er.Code != "" || er.Message != "") {
			return &APIError{
				StatusCode: resp.StatusCode,
				Code:       er.Code,
				Message:    er.Message,
			}
		}
		return &APIError{StatusCode: resp.StatusCode}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(respBody, out); err != nil {
		return fmt.Errorf("decode broker response %s: %w", path, err)
	}
	return nil
}
