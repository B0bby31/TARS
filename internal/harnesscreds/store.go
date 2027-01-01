// Package harnesscreds stores per-harness runtime credentials in Kubernetes
// Secrets (in cluster deployments) or in memory (for local/dev deployments).
// Credentials are never stored in PostgreSQL or exposed through the REST API.
package harnesscreds

import (
	"context"
	"errors"
	"maps"

	"github.com/b0bby31/tars/internal/harness"
)

// SecretPrefix prefixes Kubernetes Secrets holding harness credentials.
// It matches internal/runtime/kube.HarnessSecretPrefix.
const SecretPrefix = "tars-harness-cred-"

// ErrNotFound means no credential is stored for the requested harness.
var ErrNotFound = errors.New("harnesscreds: not found")

// Store persists per-harness credentials.
type Store interface {
	// Get returns a copy of the credential stored for harnessName, or ErrNotFound.
	Get(ctx context.Context, harnessName string) (*harness.Credential, error)
	// Put inserts or replaces the credential for cred.Harness.
	Put(ctx context.Context, cred *harness.Credential) error
	// Delete removes any stored credential for harnessName. Missing credentials return nil.
	Delete(ctx context.Context, harnessName string) error
}

func cloneCredential(c *harness.Credential) *harness.Credential {
	if c == nil {
		return nil
	}
	out := &harness.Credential{Harness: c.Harness}
	if c.Env != nil {
		out.Env = make(map[string]string, len(c.Env))
		maps.Copy(out.Env, c.Env)
	}
	if c.Files != nil {
		out.Files = make(map[string][]byte, len(c.Files))
		for k, v := range c.Files {
			if v == nil {
				out.Files[k] = nil
				continue
			}
			cp := make([]byte, len(v))
			copy(cp, v)
			out.Files[k] = cp
		}
	}
	if c.OAuthBundle != nil {
		out.OAuthBundle = make([]byte, len(c.OAuthBundle))
		copy(out.OAuthBundle, c.OAuthBundle)
	}
	return out
}
