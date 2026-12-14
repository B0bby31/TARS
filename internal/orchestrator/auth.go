package orchestrator

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// BearerAuthMiddleware enforces a static or rotated Bearer token on protected routes.
func BearerAuthMiddleware(expectedToken string, next http.Handler) http.Handler {
	expectedBytes := []byte(expectedToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(expectedBytes) == 0 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "unauthorized"})
			return
		}

		authHeader := r.Header.Get("Authorization")
		parts := strings.SplitN(authHeader, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="tars"`)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "unauthorized"})
			return
		}

		if subtle.ConstantTimeCompare([]byte(parts[1]), expectedBytes) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="tars"`)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "unauthorized"})
			return
		}

		next.ServeHTTP(w, r)
	})
}
