package conformance

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/b0bby31/tars/pkg/api"
)

// Response is a fully read HTTP response that has passed contract validation.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// Decode unmarshals the body.
func (r *Response) Decode(v any) error {
	if err := json.Unmarshal(r.Body, v); err != nil {
		return fmt.Errorf("decode %T: %w (body: %s)", v, err, truncate(r.Body))
	}
	return nil
}

// ErrorCode returns error.code of an error envelope, or "".
func (r *Response) ErrorCode() string {
	var env api.ErrorEnvelope
	if json.Unmarshal(r.Body, &env) != nil {
		return ""
	}
	return env.Error.Code
}

func truncate(b []byte) string {
	if len(b) > 400 {
		return string(b[:400]) + "…"
	}
	return string(b)
}

// RequestOption adjusts a request before it is sent.
type RequestOption func(*http.Request)

// WithHeader sets a header; an empty value removes it.
func WithHeader(name, value string) RequestOption {
	return func(r *http.Request) {
		if value == "" {
			r.Header.Del(name)
		} else {
			r.Header.Set(name, value)
		}
	}
}

// statusesByCode is the table in api-spec.md §2.6.
var statusesByCode = map[string][]int{
	api.CodeInvalidInput:          {400, 422},
	api.CodeUnauthenticated:       {401},
	api.CodeForbidden:             {403},
	api.CodeNotFound:              {404},
	api.CodeSessionClosed:         {409},
	api.CodeRunAlreadyActive:      {409},
	api.CodeRunNotActive:          {409},
	api.CodeRunIDConflict:         {409},
	api.CodeHistoryMismatch:       {409},
	api.CodeIdempotencyConflict:   {409},
	api.CodeInterruptExpired:      {410},
	api.CodeCursorExpired:         {410},
	api.CodeProfileNotRunnable:    {422},
	api.CodeConcurrencyLimit:      {429},
	api.CodeCapabilityUnsupported: {501},
	api.CodeInternalError:         {500},
}

func (e *Env) newRequest(ctx context.Context, method, path string, body any, opts []RequestOption) (*http.Request, error) {
	var reader io.Reader
	switch b := body.(type) {
	case nil:
	case []byte:
		reader = bytes.NewReader(b)
	case string:
		reader = strings.NewReader(b)
	default:
		raw, err := json.Marshal(b)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, e.BaseURL+path, reader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+e.Token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for _, opt := range opts {
		opt(req)
	}
	return req, nil
}

// Do sends a request and validates the response against the contract. A
// response that violates it is returned together with an error.
func (e *Env) Do(ctx context.Context, method, path string, body any, opts ...RequestOption) (*Response, error) {
	ctx, cancel := context.WithTimeout(ctx, e.Patience)
	defer cancel()
	req, err := e.newRequest(ctx, method, path, body, opts)
	if err != nil {
		return nil, err
	}
	httpRes, err := e.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer httpRes.Body.Close()
	raw, err := io.ReadAll(httpRes.Body)
	if err != nil {
		return nil, fmt.Errorf("%s %s: read body: %w", method, path, err)
	}
	res := &Response{Status: httpRes.StatusCode, Header: httpRes.Header, Body: raw}
	return res, e.validate(method, path, res)
}

func (e *Env) validate(method, path string, res *Response) error {
	op, ok := e.Contract.Match(method, path)
	if !ok {
		return nil // an undocumented route; the caller asserts on the status
	}
	contentType := res.Header.Get("Content-Type")
	if err := op.ValidateResponse(res.Status, contentType, res.Body); err != nil {
		return fmt.Errorf("contract violation: %w (body: %s)", err, truncate(res.Body))
	}
	if err := op.ValidateHeaders(res.Status, res.Header); err != nil {
		return fmt.Errorf("contract violation: %w", err)
	}
	if res.Status >= 400 {
		if !strings.HasPrefix(contentType, "application/json") {
			return fmt.Errorf("contract violation: %s %s → %d has content type %q, want the JSON error envelope", method, path, res.Status, contentType)
		}
		code := res.ErrorCode()
		allowed, known := statusesByCode[code]
		if known {
			match := false
			for _, s := range allowed {
				match = match || s == res.Status
			}
			if !match {
				return fmt.Errorf("contract violation: error code %s came with status %d, want one of %v", code, res.Status, allowed)
			}
		}
	}
	return nil
}

// Get is Do with GET and no body.
func (e *Env) Get(ctx context.Context, path string, opts ...RequestOption) (*Response, error) {
	return e.Do(ctx, http.MethodGet, path, nil, opts...)
}

// expectError asserts a status and error code.
func expectError(res *Response, err error, status int, code string) error {
	if err != nil {
		return err
	}
	if res.Status != status || res.ErrorCode() != code {
		return fmt.Errorf("got %d %s, want %d %s (body: %s)", res.Status, res.ErrorCode(), status, code, truncate(res.Body))
	}
	return nil
}

// expectInvalidInput accepts either status the contract allows for INVALID_INPUT.
func expectInvalidInput(res *Response, err error) error {
	if err != nil {
		return err
	}
	if (res.Status != http.StatusBadRequest && res.Status != http.StatusUnprocessableEntity) || res.ErrorCode() != api.CodeInvalidInput {
		return fmt.Errorf("got %d %s, want 400 or 422 INVALID_INPUT (body: %s)", res.Status, res.ErrorCode(), truncate(res.Body))
	}
	return nil
}

func expectStatus(res *Response, err error, status int) error {
	if err != nil {
		return err
	}
	if res.Status != status {
		return fmt.Errorf("got status %d, want %d (body: %s)", res.Status, status, truncate(res.Body))
	}
	return nil
}

// ---------------------------------------------------------------------------
// Server-sent events
// ---------------------------------------------------------------------------

// Frame is one SSE frame.
type Frame struct {
	ID    string
	Event string
	Data  []byte
}

// Seq returns the frame id as a sequence number.
func (f Frame) Seq() (int64, error) {
	seq, err := strconv.ParseInt(f.ID, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("frame id %q is not an integer", f.ID)
	}
	return seq, nil
}

// Stream is an open SSE response.
type Stream struct {
	Status     int
	Header     http.Header
	keepalives atomic.Int64

	body   io.ReadCloser
	reader *bufio.Reader
	cancel context.CancelFunc
	frames chan frameOrErr
	closed <-chan struct{} // ends pump when nobody reads frames any more
}

type frameOrErr struct {
	frame Frame
	err   error
}

// Open sends a request expecting an event stream. A non-200 response is
// returned as a validated Response instead.
func (e *Env) Open(ctx context.Context, method, path string, body any, opts ...RequestOption) (*Stream, *Response, error) {
	ctx, cancel := context.WithCancel(ctx)
	opts = append([]RequestOption{WithHeader("Accept", "text/event-stream")}, opts...)
	req, err := e.newRequest(ctx, method, path, body, opts)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	httpRes, err := e.HTTPClient.Do(req)
	if err != nil {
		cancel()
		return nil, nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	if httpRes.StatusCode != http.StatusOK {
		defer cancel()
		defer httpRes.Body.Close()
		raw, _ := io.ReadAll(httpRes.Body)
		res := &Response{Status: httpRes.StatusCode, Header: httpRes.Header, Body: raw}
		return nil, res, e.validate(method, path, res)
	}
	contentType := httpRes.Header.Get("Content-Type")
	if !strings.HasPrefix(contentType, "text/event-stream") {
		cancel()
		httpRes.Body.Close()
		return nil, nil, fmt.Errorf("contract violation: %s %s answered 200 with content type %q, want text/event-stream", method, path, contentType)
	}
	if op, ok := e.Contract.Match(method, path); ok {
		if err := op.ValidateHeaders(httpRes.StatusCode, httpRes.Header); err != nil {
			cancel()
			httpRes.Body.Close()
			return nil, nil, fmt.Errorf("contract violation: %w", err)
		}
	}
	s := &Stream{
		Status: httpRes.StatusCode, Header: httpRes.Header,
		body: httpRes.Body, reader: bufio.NewReaderSize(httpRes.Body, 64*1024), cancel: cancel,
		frames: make(chan frameOrErr, 1024), closed: ctx.Done(),
	}
	go s.pump()
	return s, nil, nil
}

// deliver hands an item to the reader. It reports false once the stream is
// closed, so that pump does not wait for ever on a full channel.
func (s *Stream) deliver(item frameOrErr) bool {
	select {
	case s.frames <- item:
		return true
	case <-s.closed:
		return false
	}
}

func (s *Stream) pump() {
	defer close(s.frames)
	var frame Frame
	var data [][]byte
	has := false
	for {
		line, err := s.reader.ReadBytes('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				s.deliver(frameOrErr{err: err})
			} else if has || len(bytes.TrimSpace(line)) > 0 {
				s.deliver(frameOrErr{err: errors.New("stream ended inside a frame")})
			}
			return
		}
		if bytes.HasSuffix(line, []byte("\r\n")) {
			s.deliver(frameOrErr{err: errors.New("contract violation: stream uses CRLF line endings, want LF")})
			return
		}
		line = bytes.TrimSuffix(line, []byte("\n"))
		switch {
		case len(line) == 0:
			if has {
				frame.Data = bytes.Join(data, []byte("\n"))
				if !s.deliver(frameOrErr{frame: frame}) {
					return
				}
			}
			frame, data, has = Frame{}, nil, false
		case line[0] == ':':
			s.keepalives.Add(1)
		default:
			name, value, _ := bytes.Cut(line, []byte(":"))
			value = bytes.TrimPrefix(value, []byte(" "))
			has = true
			switch string(name) {
			case "id":
				frame.ID = string(value)
			case "event":
				frame.Event = string(value)
			case "data":
				data = append(data, append([]byte(nil), value...))
			}
		}
	}
}

// Keepalives counts the comment lines seen so far.
func (s *Stream) Keepalives() int { return int(s.keepalives.Load()) }

// ErrStreamEnded means the server closed the stream.
var ErrStreamEnded = errors.New("stream ended")

// Next returns the next frame, ErrStreamEnded when the server closed the
// stream cleanly, or an error after the wait.
func (s *Stream) Next(wait time.Duration) (Frame, error) {
	select {
	case item, ok := <-s.frames:
		if !ok {
			return Frame{}, ErrStreamEnded
		}
		return item.frame, item.err
	case <-time.After(wait):
		return Frame{}, fmt.Errorf("no frame within %s", wait)
	}
}

// Close abandons the stream.
func (s *Stream) Close() {
	s.cancel()
	_ = s.body.Close()
}
