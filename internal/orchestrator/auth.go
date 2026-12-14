package orchestrator

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"github.com/b0bby31/tars/pkg/apis/tars/v1alpha1"
)

const (
	parentTokenPrefix = "tars_pt1."
	parentTokenDomain = "tars-parent-mcp-token-v1"
)

type mcpCallerContextKey struct{}

// MCPCaller identifies the authenticated caller invoking /mcp tools.
type MCPCaller struct {
	IsAdmin      bool
	ParentTaskID string
	ParentSpec   *v1alpha1.AgentProfileSpec
}

// ParentTokenVerifier validates a per-parent scoped Bearer token and returns
// its caller identity if the parent task is still active and eligible.
type ParentTokenVerifier interface {
	VerifyParentToken(ctx context.Context, token string) (*MCPCaller, error)
}

func withMCPCaller(ctx context.Context, caller *MCPCaller) context.Context {
	return context.WithValue(ctx, mcpCallerContextKey{}, caller)
}

func mcpCallerFromContext(ctx context.Context) (*MCPCaller, bool) {
	caller, ok := ctx.Value(mcpCallerContextKey{}).(*MCPCaller)
	return caller, ok && caller != nil
}

func deriveParentTokenKey(apiToken string) []byte {
	mac := hmac.New(sha256.New, []byte(apiToken))
	_, _ = mac.Write([]byte(parentTokenDomain))
	return mac.Sum(nil)
}

func mintParentToken(apiToken, parentTaskID string) (string, error) {
	if apiToken == "" {
		return "", errors.New("API token must be set to mint parent MCP tokens")
	}
	if parentTaskID == "" || strings.Contains(parentTaskID, ".") {
		return "", errors.New("parent task ID must be non-empty and must not contain '.'")
	}
	mac := hmac.New(sha256.New, deriveParentTokenKey(apiToken))
	_, _ = mac.Write([]byte(parentTaskID))
	return parentTokenPrefix + parentTaskID + "." + hex.EncodeToString(mac.Sum(nil)), nil
}

func parseAndVerifyParentToken(apiToken, token string) (string, bool) {
	if apiToken == "" || !strings.HasPrefix(token, parentTokenPrefix) {
		return "", false
	}
	rest := strings.TrimPrefix(token, parentTokenPrefix)
	parts := strings.SplitN(rest, ".", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", false
	}
	parentTaskID, sigHex := parts[0], parts[1]
	sig, err := hex.DecodeString(sigHex)
	if err != nil {
		return "", false
	}
	mac := hmac.New(sha256.New, deriveParentTokenKey(apiToken))
	_, _ = mac.Write([]byte(parentTaskID))
	expected := mac.Sum(nil)
	if !hmac.Equal(sig, expected) {
		return "", false
	}
	return parentTaskID, true
}

// BearerAuthMiddleware enforces a static or rotated Bearer token on protected routes.
func BearerAuthMiddleware(expectedToken string, next http.Handler) http.Handler {
	expectedBytes := []byte(expectedToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(expectedBytes) == 0 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "unauthorized"})
			return
		}

		token, ok := extractBearerToken(r)
		if !ok || subtle.ConstantTimeCompare([]byte(token), expectedBytes) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="tars"`)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "unauthorized"})
			return
		}

		next.ServeHTTP(w, r)
	})
}

// MCPAuthMiddleware authenticates /mcp requests using either the admin
// TARS_API_TOKEN or a per-parent scoped Bearer token verified by verifier.
func MCPAuthMiddleware(expectedAdminToken string, verifier ParentTokenVerifier, next http.Handler) http.Handler {
	expectedBytes := []byte(expectedAdminToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := extractBearerToken(r)
		if !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="tars"`)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "unauthorized"})
			return
		}

		if len(expectedBytes) > 0 && subtle.ConstantTimeCompare([]byte(token), expectedBytes) == 1 {
			next.ServeHTTP(w, r.WithContext(withMCPCaller(r.Context(), &MCPCaller{IsAdmin: true})))
			return
		}

		if verifier != nil {
			if caller, err := verifier.VerifyParentToken(r.Context(), token); err == nil && caller != nil {
				next.ServeHTTP(w, r.WithContext(withMCPCaller(r.Context(), caller)))
				return
			}
		}

		w.Header().Set("WWW-Authenticate", `Bearer realm="tars"`)
		writeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "unauthorized"})
	})
}

func extractBearerToken(r *http.Request) (string, bool) {
	authHeader := r.Header.Get("Authorization")
	parts := strings.SplitN(authHeader, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
		return "", false
	}
	return parts[1], true
}
