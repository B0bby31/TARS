package harnesscreds

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/b0bby31/tars/internal/harness"
)

// Kube stores per-harness credentials in Kubernetes Secrets named
// tars-harness-cred-<harness> inside a single namespace.
type Kube struct {
	Client    kubernetes.Interface
	Namespace string
}

// NewKube creates a Kubernetes Secret-backed credential store.
func NewKube(client kubernetes.Interface, namespace string) *Kube {
	return &Kube{Client: client, Namespace: namespace}
}

func secretName(harnessName string) string {
	return SecretPrefix + harnessName
}

// Get implements Store.
func (k *Kube) Get(ctx context.Context, harnessName string) (*harness.Credential, error) {
	if !harness.Supported(harnessName) {
		return nil, fmt.Errorf("unsupported harness %q", harnessName)
	}
	secret, err := k.Client.CoreV1().Secrets(k.Namespace).Get(ctx, secretName(harnessName), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if raw, ok := secret.Data["credential.json"]; ok && len(raw) > 0 {
		var cred harness.Credential
		if err := json.Unmarshal(raw, &cred); err != nil {
			return nil, fmt.Errorf("decode credential.json: %w", err)
		}
		if cred.Harness == "" {
			cred.Harness = harnessName
		}
		return &cred, nil
	}
	if bundle, ok := secret.Data["oauth-seed.tar.gz"]; ok && len(bundle) > 0 {
		cp := make([]byte, len(bundle))
		copy(cp, bundle)
		return &harness.Credential{Harness: harnessName, OAuthBundle: cp}, nil
	}
	env := make(map[string]string, len(secret.Data))
	for key, val := range secret.Data {
		env[key] = strings.TrimSpace(string(val))
	}
	return &harness.Credential{Harness: harnessName, Env: env}, nil
}

// Put implements Store.
func (k *Kube) Put(ctx context.Context, cred *harness.Credential) error {
	if cred == nil {
		return fmt.Errorf("credential must not be nil")
	}
	if !harness.Supported(cred.Harness) {
		return fmt.Errorf("unsupported harness %q", cred.Harness)
	}
	raw, err := json.Marshal(cred)
	if err != nil {
		return fmt.Errorf("encode credential: %w", err)
	}
	name := secretName(cred.Harness)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: k.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "tars-orchestrator",
				"tars.io/harness":              cred.Harness,
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"credential.json": raw,
		},
	}
	secrets := k.Client.CoreV1().Secrets(k.Namespace)
	_, err = secrets.Create(ctx, secret, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		_, err = secrets.Update(ctx, secret, metav1.UpdateOptions{})
	}
	return err
}

// Delete implements Store.
func (k *Kube) Delete(ctx context.Context, harnessName string) error {
	if !harness.Supported(harnessName) {
		return fmt.Errorf("unsupported harness %q", harnessName)
	}
	err := k.Client.CoreV1().Secrets(k.Namespace).Delete(ctx, secretName(harnessName), metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
