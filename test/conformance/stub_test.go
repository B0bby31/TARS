package conformance

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/b0bby31/tars/pkg/api"
)

// stub is the smallest backend that conforms: discovery only, every optional
// capability off. Each fault breaks it in one way the suite must catch.
type stub struct {
	noAuth         bool // serves requests without a token
	bareArray      bool // lists profiles as a JSON array
	unsorted       bool // lists profiles in descending order
	historyEditing bool // advertises the reserved flag
	plain404       bool // answers gated routes with a plain-text 404
	wrongStatus    bool // sends CAPABILITY_UNSUPPORTED with status 400
	ignoresLimit   bool // returns every profile whatever the limit
}

const stubToken = "stub-token"

func (s stub) handler() http.Handler {
	writeJSON := func(w http.ResponseWriter, status int, v any) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	fail := func(w http.ResponseWriter, status int, code string) {
		writeJSON(w, status, api.ErrorEnvelope{Error: api.ErrorEnvelopeError{Code: code, Message: code}})
	}
	profile := func(name string) api.Profile {
		return api.Profile{Name: name, Limits: api.ProfileLimits{DefaultRunTimeoutSeconds: 900, MaxRunTimeoutSeconds: 3600, MaxLifetimeSeconds: 14400}}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.noAuth && r.Header.Get("Authorization") != "Bearer "+stubToken {
			fail(w, http.StatusUnauthorized, api.CodeUnauthenticated)
			return
		}
		switch r.URL.Path {
		case "/v1/capabilities":
			caps := map[string]any{"sessions": false, "sessionTrees": false, "hibernation": false, "interrupts": false,
				"workspaces": false, "artifacts": false, "harnesses": false, "historyEditing": s.historyEditing, "liveViews": []string{}}
			writeJSON(w, http.StatusOK, map[string]any{"apiVersion": "1", "backend": "stub", "version": "0", "eventProtocol": "ag-ui/1.0", "capabilities": caps})
		case "/v1/profiles":
			names := []string{"alpha", "beta", "gamma"}
			if s.unsorted {
				sort.Sort(sort.Reverse(sort.StringSlice(names)))
			}
			if s.bareArray {
				writeJSON(w, http.StatusOK, []api.Profile{profile("alpha")})
				return
			}
			start := 0
			if c := r.URL.Query().Get("cursor"); c != "" {
				n, err := strconv.Atoi(c)
				if err != nil || n < 0 || n > len(names) {
					fail(w, http.StatusBadRequest, api.CodeInvalidInput)
					return
				}
				start = n
			}
			limit := len(names)
			if l := r.URL.Query().Get("limit"); l != "" && !s.ignoresLimit {
				limit, _ = strconv.Atoi(l)
			}
			end := min(start+limit, len(names))
			list := api.ProfileList{}
			for _, name := range names[start:end] {
				list.Items = append(list.Items, profile(name))
			}
			if end < len(names) {
				list.NextCursor = strconv.Itoa(end)
			}
			writeJSON(w, http.StatusOK, list)
		default:
			switch {
			case s.plain404:
				http.NotFound(w, r)
			case s.wrongStatus:
				fail(w, http.StatusBadRequest, api.CodeCapabilityUnsupported)
			default:
				fail(w, http.StatusNotImplemented, api.CodeCapabilityUnsupported)
			}
		}
	})
}

func runAgainst(t *testing.T, s stub) map[string]string {
	t.Helper()
	server := httptest.NewServer(s.handler())
	t.Cleanup(server.Close)
	ctx := context.Background()
	env, err := NewEnv(ctx, Config{BaseURL: server.URL, Token: stubToken})
	if err != nil {
		t.Fatal(err)
	}
	failures := map[string]string{}
	for _, r := range RunAll(ctx, env, "") {
		if r.Err != nil {
			failures[r.Name] = r.Err.Error()
		}
	}
	return failures
}

func TestSuitePassesAgainstAConformingStub(t *testing.T) {
	if failures := runAgainst(t, stub{}); len(failures) != 0 {
		t.Fatalf("a conforming stub failed: %v", failures)
	}
}

// Each fault must fail exactly the check that covers it, for the stated reason.
func TestSuiteFailsForTheRightReasons(t *testing.T) {
	cases := []struct {
		name   string
		stub   stub
		check  string
		reason string
	}{
		{"no authentication", stub{noAuth: true}, "discovery/authentication", "want 401 UNAUTHENTICATED"},
		{"bare array", stub{bareArray: true}, "discovery/profiles", "contract violation"},
		{"unsorted list", stub{unsorted: true}, "discovery/profiles", "not ordered by name"},
		{"ignored limit", stub{ignoresLimit: true}, "discovery/profiles", "for limit=1"},
		{"reserved flag on", stub{historyEditing: true}, "discovery/capabilities", "contract violation"},
		{"plain 404 for a gated route", stub{plain404: true}, "discovery/capability-gating", "status 404"},
		{"code and status disagree", stub{wrongStatus: true}, "discovery/capability-gating", "status 400 is not documented"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			failures := runAgainst(t, tc.stub)
			reason, failed := failures[tc.check]
			if !failed {
				t.Fatalf("%s did not fail; failures: %v", tc.check, failures)
			}
			if !strings.Contains(reason, tc.reason) {
				t.Fatalf("%s failed for the wrong reason:\n%s\nwant it to mention %q", tc.check, reason, tc.reason)
			}
			for name := range failures {
				// The workspaces check and the gating check both cover /v1/workspaces.
				related := name == tc.check || (tc.check == "discovery/capability-gating" && name == "discovery/workspaces")
				if !related {
					t.Errorf("unrelated check %s failed: %s", name, failures[name])
				}
			}
		})
	}
}
