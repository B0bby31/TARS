package harnesscreds

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/b0bby31/tars/internal/harness"
)

func testStoreContract(t *testing.T, st Store) {
	t.Helper()
	ctx := context.Background()

	// Unsupported harness rejected on every method.
	if _, err := st.Get(ctx, "unknown"); err == nil {
		t.Fatal("Get unknown: expected error")
	}
	if err := st.Put(ctx, &harness.Credential{Harness: "unknown"}); err == nil {
		t.Fatal("Put unknown: expected error")
	}
	if err := st.Delete(ctx, "unknown"); err == nil {
		t.Fatal("Delete unknown: expected error")
	}
	if err := st.Put(ctx, nil); err == nil {
		t.Fatal("Put nil: expected error")
	}

	// Not found initially; delete is idempotent.
	if _, err := st.Get(ctx, harness.NameClaude); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get missing = %v, want ErrNotFound", err)
	}
	if err := st.Delete(ctx, harness.NameClaude); err != nil {
		t.Fatalf("Delete missing = %v", err)
	}

	// Put & Get round trip (with files and env).
	orig := &harness.Credential{
		Harness: harness.NameClaude,
		Env:     map[string]string{"ANTHROPIC_API_KEY": "sk-1"},
		Files:   map[string][]byte{".claude.json": []byte(`{"a":1}`)},
	}
	if err := st.Put(ctx, orig); err != nil {
		t.Fatalf("Put: %v", err)
	}
	orig.Env["ANTHROPIC_API_KEY"] = "mutated"
	orig.Files[".claude.json"][0] = 'X'

	got, err := st.Get(ctx, harness.NameClaude)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Env["ANTHROPIC_API_KEY"] != "sk-1" || string(got.Files[".claude.json"]) != `{"a":1}` {
		t.Fatalf("stored credential was mutated or corrupted: %+v", got)
	}

	// Mutating returned value must not mutate stored value.
	got.Env["ANTHROPIC_API_KEY"] = "mutated2"
	got2, err := st.Get(ctx, harness.NameClaude)
	if err != nil || got2.Env["ANTHROPIC_API_KEY"] != "sk-1" {
		t.Fatalf("returned mutation leaked into store: %+v, err=%v", got2, err)
	}

	// Overwrite.
	updated := &harness.Credential{
		Harness:     harness.NameClaude,
		OAuthBundle: []byte("bundle-bytes"),
	}
	if err := st.Put(ctx, updated); err != nil {
		t.Fatalf("Put overwrite: %v", err)
	}
	got3, err := st.Get(ctx, harness.NameClaude)
	if err != nil {
		t.Fatalf("Get overwritten: %v", err)
	}
	if !bytes.Equal(got3.OAuthBundle, []byte("bundle-bytes")) || len(got3.Env) != 0 {
		t.Fatalf("unexpected overwritten cred: %+v", got3)
	}

	// Delete & confirm ErrNotFound.
	if err := st.Delete(ctx, harness.NameClaude); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := st.Get(ctx, harness.NameClaude); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after delete = %v, want ErrNotFound", err)
	}
}

func TestMemoryStore(t *testing.T) {
	testStoreContract(t, NewMemory())
}

func TestKubeStore(t *testing.T) {
	client := fake.NewSimpleClientset()
	st := NewKube(client, "agent-orchestrator")
	testStoreContract(t, st)

	ctx := context.Background()

	// Labels and Secret name on Put.
	if err := st.Put(ctx, &harness.Credential{
		Harness: harness.NameAgy,
		Env:     map[string]string{"GEMINI_API_KEY": "gm-1"},
	}); err != nil {
		t.Fatal(err)
	}
	sec, err := client.CoreV1().Secrets("agent-orchestrator").Get(ctx, SecretPrefix+harness.NameAgy, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if sec.Labels["app.kubernetes.io/managed-by"] != "tars-orchestrator" || sec.Labels["tars.io/harness"] != harness.NameAgy {
		t.Fatalf("unexpected secret labels: %v", sec.Labels)
	}

	// Fallback: oauth-seed.tar.gz.
	_, err = client.CoreV1().Secrets("agent-orchestrator").Update(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: SecretPrefix + harness.NameAgy, Namespace: "agent-orchestrator"},
		Data:       map[string][]byte{"oauth-seed.tar.gz": []byte("tar-data")},
	}, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := st.Get(ctx, harness.NameAgy)
	if err != nil || !bytes.Equal(got.OAuthBundle, []byte("tar-data")) {
		t.Fatalf("fallback oauth-seed: %+v err=%v", got, err)
	}

	// Fallback: plain env map.
	_, err = client.CoreV1().Secrets("agent-orchestrator").Update(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: SecretPrefix + harness.NameAgy, Namespace: "agent-orchestrator"},
		Data:       map[string][]byte{"GEMINI_API_KEY": []byte("gm-2\n")},
	}, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got, err = st.Get(ctx, harness.NameAgy)
	wantEnv := map[string]string{"GEMINI_API_KEY": "gm-2"}
	if err != nil || !reflect.DeepEqual(got.Env, wantEnv) {
		t.Fatalf("fallback env: %+v err=%v", got, err)
	}
}
