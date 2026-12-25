// Package viewtoken signs and verifies viewer tokens: short-lived
// credentials for watching one live view. The orchestrator signs with a
// private key; the stream proxy verifies with public keys and nothing else.
// A token is a JWT signed with Ed25519.
package viewtoken

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Audience is who viewer tokens are for.
const Audience = "tars-stream-proxy"

// Claims say what a token lets its bearer watch.
type Claims struct {
	// View is the view's id; Session the session it belongs to.
	View    string `json:"sub"`
	Session string `json:"sid"`
	// Kind is the view's kind, which decides what the proxy lets through.
	Kind string `json:"kind"`
	// Sandbox is the sandbox to connect to.
	Sandbox  string `json:"sbx"`
	Audience string `json:"aud"`
	IssuedAt int64  `json:"iat"`
	Expires  int64  `json:"exp"`
}

var b64 = base64.RawURLEncoding

// KeyID names a public key: the start of its hash.
func KeyID(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:8])
}

// Signer signs tokens.
type Signer struct {
	key ed25519.PrivateKey
	kid string
}

// NewSigner returns a signer for a private key.
func NewSigner(key ed25519.PrivateKey) *Signer {
	return &Signer{key: key, kid: KeyID(key.Public().(ed25519.PublicKey))}
}

// Public returns the key tokens are verified with.
func (s *Signer) Public() ed25519.PublicKey { return s.key.Public().(ed25519.PublicKey) }

// Sign returns a token for the claims, valid from now for ttl.
func (s *Signer) Sign(c Claims, now time.Time, ttl time.Duration) (token string, expires time.Time, err error) {
	if c.View == "" || c.Session == "" || c.Kind == "" || c.Sandbox == "" {
		return "", time.Time{}, errors.New("viewtoken: a token names a view, its session, its kind and its sandbox")
	}
	expires = now.Add(ttl).UTC().Truncate(time.Second)
	c.Audience, c.IssuedAt, c.Expires = Audience, now.Unix(), expires.Unix()
	header, _ := json.Marshal(map[string]string{"alg": "EdDSA", "typ": "JWT", "kid": s.kid})
	body, err := json.Marshal(c)
	if err != nil {
		return "", time.Time{}, err
	}
	signed := b64.EncodeToString(header) + "." + b64.EncodeToString(body)
	return signed + "." + b64.EncodeToString(ed25519.Sign(s.key, []byte(signed))), expires, nil
}

// Verifier checks tokens against the public keys it trusts. More than one
// key lets the signing key be replaced without a moment when tokens fail.
type Verifier struct {
	mu   sync.RWMutex
	keys map[string]ed25519.PublicKey
}

// NewVerifier returns a verifier trusting keys.
func NewVerifier(keys ...ed25519.PublicKey) *Verifier {
	v := &Verifier{}
	v.SetKeys(keys...)
	return v
}

// SetKeys replaces the keys the verifier trusts, for when the file they
// come from has changed.
func (v *Verifier) SetKeys(keys ...ed25519.PublicKey) {
	trusted := make(map[string]ed25519.PublicKey, len(keys))
	for _, k := range keys {
		trusted[KeyID(k)] = k
	}
	v.mu.Lock()
	v.keys = trusted
	v.mu.Unlock()
}

// ErrInvalid is what Verify returns for any token it does not accept. Why
// is not said to whoever presented it.
var ErrInvalid = errors.New("viewtoken: invalid token")

// Verify returns the claims of a token that one of the keys signed, that is
// for the stream proxy and that has not expired.
func (v *Verifier) Verify(token string, now time.Time) (Claims, error) {
	var c Claims
	parts := strings.Split(token, ".")
	if len(parts) != 3 || len(token) > 4096 {
		return c, ErrInvalid
	}
	rawHeader, err1 := b64.DecodeString(parts[0])
	body, err2 := b64.DecodeString(parts[1])
	sig, err3 := b64.DecodeString(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		return c, ErrInvalid
	}
	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	// The algorithm is fixed: a token cannot choose how it is checked.
	if json.Unmarshal(rawHeader, &header) != nil || header.Alg != "EdDSA" {
		return c, ErrInvalid
	}
	v.mu.RLock()
	key, ok := v.keys[header.Kid]
	v.mu.RUnlock()
	if !ok || !ed25519.Verify(key, []byte(parts[0]+"."+parts[1]), sig) {
		return c, ErrInvalid
	}
	if json.Unmarshal(body, &c) != nil || c.Audience != Audience || c.View == "" || c.Sandbox == "" || c.Kind == "" {
		return Claims{}, ErrInvalid
	}
	if c.Expires == 0 || !now.Before(time.Unix(c.Expires, 0)) {
		return Claims{}, ErrInvalid
	}
	return c, nil
}

// ParsePrivateKey reads an Ed25519 private key from PEM (PKCS #8), as
// `openssl genpkey -algorithm ed25519` writes it.
func ParsePrivateKey(pemBytes []byte) (ed25519.PrivateKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, errors.New("viewtoken: no PEM block in the signing key")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("viewtoken: signing key: %w", err)
	}
	key, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return nil, errors.New("viewtoken: the signing key is not an Ed25519 key")
	}
	return key, nil
}

// ParsePublicKeys reads every Ed25519 public key in a PEM file, as
// `openssl pkey -pubout` writes them.
func ParsePublicKeys(pemBytes []byte) ([]ed25519.PublicKey, error) {
	var out []ed25519.PublicKey
	for {
		var block *pem.Block
		block, pemBytes = pem.Decode(pemBytes)
		if block == nil {
			break
		}
		parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("viewtoken: public key: %w", err)
		}
		key, ok := parsed.(ed25519.PublicKey)
		if !ok {
			return nil, errors.New("viewtoken: a public key is not an Ed25519 key")
		}
		out = append(out, key)
	}
	if len(out) == 0 {
		return nil, errors.New("viewtoken: no public key found")
	}
	return out, nil
}

// Generate returns a new key pair as PEM, for tests and for setting up.
func Generate() (privatePEM, publicPEM []byte, err error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	pubDER, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}), nil
}
