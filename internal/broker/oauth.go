package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/b0bby31/tars/internal/harness"
)

const (
	defaultLoginTTL        = 10 * time.Minute
	defaultMaxPendingLogin = 32
)

// OAuthSession represents one in-flight headless OAuth CLI session.
type OAuthSession struct {
	AuthURL      string
	Instructions string
	Complete     func(ctx context.Context, code, callbackURL string) (*harness.Credential, error)
	Close        func() error
}

// OAuthDriver launches a harness-specific interactive login flow inside an
// isolated temporary HOME directory.
type OAuthDriver interface {
	Start(ctx context.Context, homeDir, redirectURI string) (*OAuthSession, error)
}

type pendingLogin struct {
	id        string
	harness   string
	homeDir   string
	session   *OAuthSession
	expiresAt time.Time
}

func (p *pendingLogin) cleanup() {
	if p.session != nil && p.session.Close != nil {
		_ = p.session.Close()
	}
	if p.homeDir != "" {
		_ = os.RemoveAll(p.homeDir)
	}
}

// OAuthManager tracks pending two-step headless OAuth login sessions with
// bounded concurrency, expiry, atomic one-shot completion, and temp-dir cleanup.
type OAuthManager struct {
	Drivers    map[string]OAuthDriver
	TTL        time.Duration
	MaxPending int
	Now        func() time.Time

	mu      sync.Mutex
	pending map[string]*pendingLogin
	closed  bool
}

func (m *OAuthManager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func (m *OAuthManager) ttl() time.Duration {
	if m.TTL > 0 {
		return m.TTL
	}
	return defaultLoginTTL
}

func (m *OAuthManager) maxPending() int {
	if m.MaxPending > 0 {
		return m.MaxPending
	}
	return defaultMaxPendingLogin
}

func (m *OAuthManager) reapExpiredLocked(now time.Time) []*pendingLogin {
	var expired []*pendingLogin
	for id, entry := range m.pending {
		if !now.Before(entry.expiresAt) {
			expired = append(expired, entry)
			delete(m.pending, id)
		}
	}
	return expired
}

// Start begins a new OAuth login session for harnessName.
func (m *OAuthManager) Start(ctx context.Context, harnessName, redirectURI string) (LoginStartResponse, error) {
	if !harness.Supported(harnessName) {
		return LoginStartResponse{}, fmt.Errorf("%w: %q", ErrUnsupportedHarness, harnessName)
	}
	driver := m.Drivers[harnessName]
	if driver == nil {
		return LoginStartResponse{}, fmt.Errorf("%w: oauth driver not configured for %q", ErrUnsupportedHarness, harnessName)
	}

	now := m.now()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return LoginStartResponse{}, ErrLoginExpired
	}
	expired := m.reapExpiredLocked(now)
	atLimit := len(m.pending) >= m.maxPending()
	m.mu.Unlock()
	for _, e := range expired {
		e.cleanup()
	}
	if atLimit {
		return LoginStartResponse{}, ErrTooManyLogins
	}

	homeDir, err := os.MkdirTemp("", "tars-oauth-*")
	if err != nil {
		return LoginStartResponse{}, fmt.Errorf("create login home dir: %w", err)
	}
	if err := os.Chmod(homeDir, 0o700); err != nil {
		_ = os.RemoveAll(homeDir)
		return LoginStartResponse{}, fmt.Errorf("chmod login home dir: %w", err)
	}

	sess, err := driver.Start(ctx, homeDir, redirectURI)
	if err != nil {
		_ = os.RemoveAll(homeDir)
		return LoginStartResponse{}, err
	}
	if sess == nil || sess.Complete == nil {
		if sess != nil && sess.Close != nil {
			_ = sess.Close()
		}
		_ = os.RemoveAll(homeDir)
		return LoginStartResponse{}, fmt.Errorf("oauth driver for %s returned incomplete session", harnessName)
	}

	id, err := newLoginID()
	if err != nil {
		if sess.Close != nil {
			_ = sess.Close()
		}
		_ = os.RemoveAll(homeDir)
		return LoginStartResponse{}, fmt.Errorf("generate login id: %w", err)
	}

	expiresAt := m.now().Add(m.ttl())
	entry := &pendingLogin{
		id:        id,
		harness:   harnessName,
		homeDir:   homeDir,
		session:   sess,
		expiresAt: expiresAt,
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		entry.cleanup()
		return LoginStartResponse{}, ErrLoginExpired
	}
	if m.pending == nil {
		m.pending = map[string]*pendingLogin{}
	}
	expired = m.reapExpiredLocked(m.now())
	if len(m.pending) >= m.maxPending() {
		m.mu.Unlock()
		for _, e := range expired {
			e.cleanup()
		}
		entry.cleanup()
		return LoginStartResponse{}, ErrTooManyLogins
	}
	m.pending[id] = entry
	m.mu.Unlock()
	for _, e := range expired {
		e.cleanup()
	}

	return LoginStartResponse{
		LoginID:      id,
		AuthURL:      sess.AuthURL,
		ExpiresAt:    expiresAt.UTC(),
		Instructions: sess.Instructions,
	}, nil
}

// Complete atomically consumes a pending login session and returns the
// harvested harness.Credential along with the session's harness name.
func (m *OAuthManager) Complete(ctx context.Context, harnessName, loginID, code, callbackURL string) (string, *harness.Credential, error) {
	if loginID == "" {
		return "", nil, ErrLoginNotFound
	}
	now := m.now()

	m.mu.Lock()
	entry, ok := m.pending[loginID]
	if !ok {
		expired := m.reapExpiredLocked(now)
		m.mu.Unlock()
		for _, e := range expired {
			e.cleanup()
		}
		return "", nil, ErrLoginNotFound
	}
	if harnessName != "" && entry.harness != harnessName {
		expired := m.reapExpiredLocked(now)
		m.mu.Unlock()
		for _, e := range expired {
			e.cleanup()
		}
		return "", nil, ErrLoginNotFound
	}
	delete(m.pending, loginID)
	expired := m.reapExpiredLocked(now)
	isExpired := !now.Before(entry.expiresAt)
	m.mu.Unlock()

	for _, e := range expired {
		e.cleanup()
	}
	defer entry.cleanup()

	if isExpired {
		return "", nil, ErrLoginExpired
	}
	cred, err := entry.session.Complete(ctx, code, callbackURL)
	if err != nil {
		return "", nil, err
	}
	if cred == nil {
		return "", nil, &AuthError{Message: fmt.Sprintf("%s login did not produce a credential", entry.harness)}
	}
	if cred.Harness == "" {
		cred.Harness = entry.harness
	}
	return entry.harness, cred, nil
}

// PendingCount returns the current number of tracked pending sessions (for tests).
func (m *OAuthManager) PendingCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.pending)
}

// Close cancels and removes all pending login sessions and their temp dirs.
func (m *OAuthManager) Close() {
	m.mu.Lock()
	m.closed = true
	entries := make([]*pendingLogin, 0, len(m.pending))
	for id, entry := range m.pending {
		entries = append(entries, entry)
		delete(m.pending, id)
	}
	m.mu.Unlock()
	for _, entry := range entries {
		entry.cleanup()
	}
}

func newLoginID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "login_" + hex.EncodeToString(raw[:]), nil
}
