package viewtoken

import (
	"crypto/ed25519"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func pair(t *testing.T) (*Signer, ed25519.PublicKey) {
	t.Helper()
	private, public, err := Generate()
	if err != nil {
		t.Fatal(err)
	}
	key, err := ParsePrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := ParsePublicKeys(public)
	if err != nil || len(keys) != 1 {
		t.Fatalf("public keys: %v, %v", keys, err)
	}
	return NewSigner(key), keys[0]
}

var claims = Claims{View: "vw_1", Session: "s1", Kind: "vnc", Sandbox: "sandbox-abc"}

func TestSignAndVerify(t *testing.T) {
	signer, public := pair(t)
	now := time.Unix(1_800_000_000, 0)
	token, expires, err := signer.Sign(claims, now, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !expires.Equal(now.Add(5 * time.Minute)) {
		t.Fatalf("expires %v", expires)
	}
	// Only what a WebSocket subprotocol may contain.
	if strings.Trim(token, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.") != "" {
		t.Fatalf("token has characters a subprotocol cannot carry: %q", token)
	}
	got, err := NewVerifier(public).Verify(token, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	want := claims
	want.Audience, want.IssuedAt, want.Expires = Audience, now.Unix(), expires.Unix()
	if got != want {
		t.Fatalf("claims %+v, want %+v", got, want)
	}

	// A second trusted key does not get in the way: rotation with overlap.
	other, otherPublic := pair(t)
	both := NewVerifier(otherPublic, public)
	if _, err := both.Verify(token, now); err != nil {
		t.Errorf("with two keys: %v", err)
	}
	old, _, _ := other.Sign(claims, now, time.Minute)
	if _, err := both.Verify(old, now); err != nil {
		t.Errorf("the other key's token: %v", err)
	}
}

func TestVerifyRefuses(t *testing.T) {
	signer, public := pair(t)
	stranger, _ := pair(t)
	now := time.Unix(1_800_000_000, 0)
	v := NewVerifier(public)
	good, _, _ := signer.Sign(claims, now, time.Minute)
	parts := strings.Split(good, ".")

	forge := func(header map[string]string, body any, sign func([]byte) []byte) string {
		h, _ := json.Marshal(header)
		b, _ := json.Marshal(body)
		signed := b64.EncodeToString(h) + "." + b64.EncodeToString(b)
		return signed + "." + b64.EncodeToString(sign([]byte(signed)))
	}
	own := func(msg []byte) []byte { return ed25519.Sign(signer.key, msg) }
	header := map[string]string{"alg": "EdDSA", "kid": signer.kid}
	body := claims
	body.Audience, body.Expires = Audience, now.Add(time.Minute).Unix()
	if _, err := v.Verify(forge(header, body, own), now); err != nil {
		t.Fatalf("the forging helper makes no valid token: %v", err)
	}
	wrongAudience, noExpiry, noSandbox := body, body, body
	wrongAudience.Audience, noExpiry.Expires, noSandbox.Sandbox = "someone-else", 0, ""

	strangers, _, _ := stranger.Sign(claims, now, time.Minute)
	changed := *new(Claims)
	changed = body
	changed.View = "vw_2"
	changedBody, _ := json.Marshal(changed)

	for name, token := range map[string]string{
		"empty":                   "",
		"not a token":             "abc",
		"expired":                 good,
		"another key":             strangers,
		"another key, our key id": forge(header, body, func(msg []byte) []byte { return ed25519.Sign(stranger.key, msg) }),
		"a changed body":          parts[0] + "." + b64.EncodeToString(changedBody) + "." + parts[2],
		"no signature":            parts[0] + "." + parts[1] + ".",
		"alg none":                forge(map[string]string{"alg": "none", "kid": signer.kid}, body, func([]byte) []byte { return nil }),
		"another algorithm":       forge(map[string]string{"alg": "HS256", "kid": signer.kid}, body, own),
		"an unknown key id":       forge(map[string]string{"alg": "EdDSA", "kid": "0000"}, body, own),
		"another audience":        forge(header, wrongAudience, own),
		"no expiry":               forge(header, noExpiry, own),
		"no sandbox":              forge(header, noSandbox, own),
		"too long":                good + strings.Repeat("A", 5000),
	} {
		at := now
		if name == "expired" {
			at = now.Add(time.Minute)
		}
		if got, err := v.Verify(token, at); err != ErrInvalid || got != (Claims{}) {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
	}
	if _, _, err := signer.Sign(Claims{View: "v"}, now, time.Minute); err == nil {
		t.Error("a token without a sandbox was signed")
	}
	if _, err := ParsePrivateKey([]byte("nonsense")); err == nil {
		t.Error("nonsense parsed as a private key")
	}
	if _, err := ParsePublicKeys([]byte("nonsense")); err == nil {
		t.Error("nonsense parsed as public keys")
	}
}
