package conformance

import (
	"os"
	"testing"
)

// TestConformance runs the suite against a live backend:
//
//	CONFORMANCE_BASE_URL=http://localhost:8080 CONFORMANCE_TOKEN=... go test ./test/conformance
//
// CONFORMANCE_SCRIPTED=1 says the default profile's agent is the fake harness.
func TestConformance(t *testing.T) {
	baseURL := os.Getenv("CONFORMANCE_BASE_URL")
	if baseURL == "" {
		t.Skip("CONFORMANCE_BASE_URL is not set")
	}
	Run(t, Config{BaseURL: baseURL, Token: os.Getenv("CONFORMANCE_TOKEN"), Scripted: os.Getenv("CONFORMANCE_SCRIPTED") == "1"})
}
