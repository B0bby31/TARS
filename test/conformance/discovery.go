package conformance

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/b0bby31/tars/pkg/api"
)

// unknownID is a well-formed session ID that no backend should hold.
const unknownID = "conformance-no-such-session"

func init() {
	register(
		Check{Name: "discovery/capabilities", Run: checkCapabilities},
		Check{Name: "discovery/authentication", Run: checkAuthentication},
		Check{Name: "discovery/profiles", Run: checkProfiles},
		Check{Name: "discovery/workspaces", Run: checkWorkspaces},
		Check{Name: "discovery/capability-gating", Run: checkCapabilityGating},
		Check{Name: "errors/not-found", Needs: needsSessions, Run: checkNotFound},
		Check{Name: "errors/invalid-input", Needs: needsSessions, Run: checkInvalidInput},
	)
}

func checkCapabilities(ctx context.Context, e *Env) error {
	res, err := e.Get(ctx, "/v1/capabilities")
	if err := expectStatus(res, err, http.StatusOK); err != nil {
		return err
	}
	var caps api.CapabilitiesResponse
	if err := res.Decode(&caps); err != nil {
		return err
	}
	var p problems
	if caps.APIVersion != "1" {
		p.addf("apiVersion is %q, want \"1\"", caps.APIVersion)
	}
	if caps.EventProtocol != "ag-ui/1.0" {
		p.addf("eventProtocol is %q, want \"ag-ui/1.0\"", caps.EventProtocol)
	}
	if caps.Capabilities.HistoryEditing {
		p.addf("historyEditing must be false in v1")
	}
	if caps.Backend == "" {
		p.addf("backend is empty")
	}
	return p.err()
}

func checkAuthentication(ctx context.Context, e *Env) error {
	var p problems
	paths := []string{"/v1/capabilities", "/v1/profiles", "/v1/events"}
	for _, path := range paths {
		res, err := e.Get(ctx, path, WithHeader("Authorization", ""))
		if err := expectError(res, err, http.StatusUnauthorized, api.CodeUnauthenticated); err != nil {
			p.addf("GET %s without a token: %v", path, err)
		}
		res, err = e.Get(ctx, path, WithHeader("Authorization", "Bearer conformance-wrong-token"))
		if err := expectError(res, err, http.StatusUnauthorized, api.CodeUnauthenticated); err != nil {
			p.addf("GET %s with a wrong token: %v", path, err)
		}
	}
	return p.err()
}

// listAll pages through a list endpoint with the given page size and returns
// the raw items in order.
func listAll[T any](ctx context.Context, e *Env, path string, limit int, decode func(*Response) (items []T, next string, err error)) ([]T, error) {
	var out []T
	cursor := ""
	for page := 0; ; page++ {
		if page > 10000 {
			return nil, fmt.Errorf("GET %s: pagination does not end", path)
		}
		q := url.Values{}
		if limit > 0 {
			q.Set("limit", fmt.Sprint(limit))
		}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		full := path
		if len(q) > 0 && strings.Contains(path, "?") {
			full += "&" + q.Encode()
		} else if len(q) > 0 {
			full += "?" + q.Encode()
		}
		res, err := e.Get(ctx, full)
		if err := expectStatus(res, err, http.StatusOK); err != nil {
			return nil, err
		}
		items, next, err := decode(res)
		if err != nil {
			return nil, err
		}
		if limit > 0 && len(items) > limit {
			return nil, fmt.Errorf("GET %s returned %d items for limit=%d", full, len(items), limit)
		}
		out = append(out, items...)
		if next == "" {
			return out, nil
		}
		if len(items) == 0 {
			return nil, fmt.Errorf("GET %s returned nextCursor with an empty page", full)
		}
		cursor = next
	}
}

func checkProfiles(ctx context.Context, e *Env) error {
	decode := func(res *Response) ([]api.Profile, string, error) {
		var list api.ProfileList
		err := res.Decode(&list)
		return list.Items, list.NextCursor, err
	}
	all, err := listAll(ctx, e, "/v1/profiles", 0, decode)
	if err != nil {
		return err
	}
	var p problems
	names := make([]string, len(all))
	for i, profile := range all {
		names[i] = profile.Name
	}
	if !sort.StringsAreSorted(names) {
		p.addf("profiles are not ordered by name ascending: %v", names)
	}
	paged, err := listAll(ctx, e, "/v1/profiles", 1, decode)
	if err != nil {
		p.addf("paging with limit=1: %v", err)
	} else if len(paged) != len(all) {
		p.addf("paging with limit=1 returned %d profiles, the unpaged list %d", len(paged), len(all))
	} else {
		for i := range paged {
			if paged[i].Name != names[i] {
				p.addf("paging with limit=1 changed the order at index %d", i)
				break
			}
		}
	}
	return p.err()
}

func checkWorkspaces(ctx context.Context, e *Env) error {
	if !e.Caps.Capabilities.Workspaces {
		res, err := e.Get(ctx, "/v1/workspaces")
		return expectError(res, err, http.StatusNotImplemented, api.CodeCapabilityUnsupported)
	}
	all, err := listAll(ctx, e, "/v1/workspaces", 0, func(res *Response) ([]api.Workspace, string, error) {
		var list api.WorkspaceList
		err := res.Decode(&list)
		return list.Items, list.NextCursor, err
	})
	if err != nil {
		return err
	}
	names := make([]string, len(all))
	for i, w := range all {
		names[i] = w.Name
	}
	if !sort.StringsAreSorted(names) {
		return fmt.Errorf("workspaces are not ordered by name ascending: %v", names)
	}
	return nil
}

// checkCapabilityGating asserts 501 for every endpoint behind a false flag.
func checkCapabilityGating(ctx context.Context, e *Env) error {
	caps := e.Caps.Capabilities
	type gated struct {
		off    bool
		flag   string
		method string
		path   string
	}
	session := "/v1/sessions/" + unknownID
	endpoints := []gated{
		{!caps.Harnesses, "harnesses", http.MethodGet, "/v1/harnesses"},
		{!caps.Harnesses, "harnesses", http.MethodPost, "/v1/harnesses/claude/login"},
		{!caps.Harnesses, "harnesses", http.MethodDelete, "/v1/harnesses/claude/auth"},
		{!caps.Harnesses, "harnesses", http.MethodPost, "/v1/harnesses/claude/models/refresh"},
		{!caps.Workspaces, "workspaces", http.MethodGet, "/v1/workspaces"},
		{!caps.Interrupts, "interrupts", http.MethodGet, "/v1/interrupts"},
		{!caps.SessionTrees, "sessionTrees", http.MethodGet, session + "/tree"},
		{len(caps.LiveViews) == 0, "liveViews", http.MethodGet, session + "/views"},
		{len(caps.LiveViews) == 0, "liveViews", http.MethodPost, session + "/views/conformance-view/token"},
		{!caps.Artifacts, "artifacts", http.MethodGet, session + "/artifacts"},
		{!caps.Artifacts, "artifacts", http.MethodGet, session + "/artifacts/conformance-artifact"},
	}
	var p problems
	for _, g := range endpoints {
		if !g.off {
			continue
		}
		res, err := e.Do(ctx, g.method, g.path, nil)
		if err := expectError(res, err, http.StatusNotImplemented, api.CodeCapabilityUnsupported); err != nil {
			p.addf("%s %s with %s off: %v", g.method, g.path, g.flag, err)
		}
	}
	return p.err()
}

func checkNotFound(ctx context.Context, e *Env) error {
	var p problems
	session := "/v1/sessions/" + unknownID
	for _, path := range []string{session, session + "/runs", session + "/runs/conformance-run", session + "/messages", session + "/events", session + "/logs"} {
		res, err := e.Get(ctx, path)
		if err := expectError(res, err, http.StatusNotFound, api.CodeNotFound); err != nil {
			p.addf("GET %s: %v", path, err)
		}
	}
	for _, path := range []string{session + "/cancel", session + "/close"} {
		res, err := e.Do(ctx, http.MethodPost, path, nil)
		if err := expectError(res, err, http.StatusNotFound, api.CodeNotFound); err != nil {
			p.addf("POST %s: %v", path, err)
		}
	}
	return p.err()
}

func checkInvalidInput(ctx context.Context, e *Env) error {
	var p problems
	invalid := func(what string, body any) {
		res, err := e.Do(ctx, http.MethodPost, "/v1/sessions", body)
		if err := expectInvalidInput(res, err); err != nil {
			p.addf("%s: %v", what, err)
		}
	}
	message := map[string]any{"id": "m1", "role": "user", "content": "hello"}
	invalid("malformed JSON", `{"threadId":`)
	invalid("a body that is not an object", `[]`)
	invalid("a missing runId", map[string]any{"threadId": "conformance-invalid-1", "messages": []any{message}})
	invalid("a missing messages list", map[string]any{"threadId": "conformance-invalid-2", "runId": "r1"})
	invalid("a threadId outside the allowed alphabet", map[string]any{"threadId": "has spaces/and?marks", "runId": "r1", "messages": []any{message}})
	invalid("a threadId of 129 characters", map[string]any{"threadId": string(make129()), "runId": "r1", "messages": []any{message}})
	invalid("forwardedProps: null", map[string]any{"threadId": "conformance-invalid-3", "runId": "r1", "messages": []any{message}, "forwardedProps": nil})
	invalid("a message with an unknown role", map[string]any{"threadId": "conformance-invalid-4", "runId": "r1",
		"messages": []any{map[string]any{"id": "m1", "role": "narrator", "content": "x"}}})
	for what, part := range map[string]map[string]any{
		"a text part without text":           {"type": "text"},
		"a text part whose text is a number": {"type": "text", "text": 5},
		"an image part without a source":     {"type": "image"},
	} {
		invalid(what, map[string]any{"threadId": "conformance-invalid-part", "runId": "r1",
			"messages": []any{map[string]any{"id": "m1", "role": "user", "content": []any{part}}}})
	}
	invalid("session options of the wrong type", map[string]any{"threadId": "conformance-invalid-5", "runId": "r1", "messages": []any{message},
		"forwardedProps": map[string]any{"session": map[string]any{"lifecycle": map[string]any{"idleTtlSeconds": "soon"}}}})

	for _, query := range []string{"limit=0", "limit=many", "cursor=not-a-cursor", "depth=-1", "status=sleeping"} {
		res, err := e.Get(ctx, "/v1/sessions?"+query)
		if err := expectInvalidInput(res, err); err != nil {
			p.addf("GET /v1/sessions?%s: %v", query, err)
		}
	}
	return p.err()
}

func make129() []byte {
	b := make([]byte, 129)
	for i := range b {
		b[i] = 'a'
	}
	return b
}
