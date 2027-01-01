package harnesscreds

import (
	"context"
	"fmt"
	"sync"

	"github.com/b0bby31/tars/internal/harness"
)

// Memory is a thread-safe in-memory Store for local/dev mode and tests.
type Memory struct {
	mu    sync.RWMutex
	creds map[string]*harness.Credential
}

// NewMemory creates an empty in-memory credential store.
func NewMemory() *Memory {
	return &Memory{creds: map[string]*harness.Credential{}}
}

// Get implements Store.
func (m *Memory) Get(_ context.Context, harnessName string) (*harness.Credential, error) {
	if !harness.Supported(harnessName) {
		return nil, fmt.Errorf("unsupported harness %q", harnessName)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	cred, ok := m.creds[harnessName]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneCredential(cred), nil
}

// Put implements Store.
func (m *Memory) Put(_ context.Context, cred *harness.Credential) error {
	if cred == nil {
		return fmt.Errorf("credential must not be nil")
	}
	if !harness.Supported(cred.Harness) {
		return fmt.Errorf("unsupported harness %q", cred.Harness)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.creds == nil {
		m.creds = map[string]*harness.Credential{}
	}
	m.creds[cred.Harness] = cloneCredential(cred)
	return nil
}

// Delete implements Store.
func (m *Memory) Delete(_ context.Context, harnessName string) error {
	if !harness.Supported(harnessName) {
		return fmt.Errorf("unsupported harness %q", harnessName)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.creds, harnessName)
	return nil
}
