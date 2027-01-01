package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/b0bby31/tars/internal/harness"
)

const (
	defaultServiceAccountDir     = "/var/run/secrets/kubernetes.io/serviceaccount"
	defaultOAuthSecretName       = "agy-oauth-bundle"
	defaultOAuthSecretNS         = "agent-orchestrator"
	maxSecretArchiveBytes    int = 700 << 10 // ~700 KiB raw so base64 stays below K8s 1 MiB Secret limit
)

type k8sClientConfig struct {
	APIServer        string
	BearerToken      string
	CAPath           string
	InsecureSkipTLS  bool
	DefaultNamespace string
}

func loadK8sClientConfig(getenv func(string) string, saDir string) (*k8sClientConfig, bool, error) {
	if explicitServer := strings.TrimSpace(getenv("KUBE_API_SERVER")); explicitServer != "" {
		token := strings.TrimSpace(getenv("KUBE_BEARER_TOKEN"))
		if token == "" {
			return nil, true, errors.New("KUBE_BEARER_TOKEN is required when KUBE_API_SERVER is set")
		}
		insecure := strings.EqualFold(strings.TrimSpace(getenv("KUBE_INSECURE_SKIP_TLS_VERIFY")), "true")
		return &k8sClientConfig{
			APIServer:        strings.TrimRight(explicitServer, "/"),
			BearerToken:      token,
			CAPath:           strings.TrimSpace(getenv("KUBE_CA_CERT")),
			InsecureSkipTLS:  insecure,
			DefaultNamespace: defaultOAuthSecretNS,
		}, true, nil
	}

	host := strings.TrimSpace(getenv("KUBERNETES_SERVICE_HOST"))
	port := strings.TrimSpace(getenv("KUBERNETES_SERVICE_PORT"))
	if host == "" || port == "" {
		return nil, false, nil
	}

	tokenPath := filepath.Join(saDir, "token")
	tokenBytes, err := os.ReadFile(tokenPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, true, fmt.Errorf("read serviceaccount token %s: %w", tokenPath, err)
	}
	token := strings.TrimSpace(string(tokenBytes))
	if token == "" {
		return nil, true, fmt.Errorf("serviceaccount token %s is empty", tokenPath)
	}

	ns := defaultOAuthSecretNS
	if nsBytes, err := os.ReadFile(filepath.Join(saDir, "namespace")); err == nil {
		if trimmed := strings.TrimSpace(string(nsBytes)); trimmed != "" {
			ns = trimmed
		}
	}

	caPath := filepath.Join(saDir, "ca.crt")
	if _, err := os.Stat(caPath); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, true, fmt.Errorf("stat serviceaccount CA %s: %w", caPath, err)
		}
		caPath = ""
	}

	return &k8sClientConfig{
		APIServer:        "https://" + net.JoinHostPort(host, port),
		BearerToken:      token,
		CAPath:           caPath,
		DefaultNamespace: ns,
	}, true, nil
}

func buildHTTPClient(cfg *k8sClientConfig) (*http.Client, error) {
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	if cfg.InsecureSkipTLS {
		tlsCfg.InsecureSkipVerify = true
	} else if cfg.CAPath != "" {
		pemBytes, err := os.ReadFile(cfg.CAPath)
		if err != nil {
			return nil, fmt.Errorf("read CA certificate %s: %w", cfg.CAPath, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse CA certificate %s: no valid PEM certificates found", cfg.CAPath)
		}
		tlsCfg.RootCAs = pool
	}

	transport := &http.Transport{
		TLSClientConfig: tlsCfg,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   30 * time.Second,
	}, nil
}

func shouldSkipOAuthArchivePath(relToHome string) bool {
	slashPath := filepath.ToSlash(relToHome)
	switch slashPath {
	case ".gemini/config/mcp_config.json",
		".gemini/config/rules",
		".gemini/config/skills",
		".gemini/GEMINI.md",
		".gemini/antigravity-cli/settings.json",
		".gemini/antigravity-cli/mcp":
		return true
	}
	for _, dir := range []string{".gemini/antigravity-cli/mcp/", ".gemini/config/rules/", ".gemini/config/skills/"} {
		if strings.HasPrefix(slashPath, dir) {
			return true
		}
	}
	if strings.HasSuffix(slashPath, ".log") {
		return true
	}
	return false
}

// leadsOutside reports whether the link at path resolves, through whatever
// links are on the way, to somewhere outside homeDir. A link that resolves
// to nothing leads nowhere.
func leadsOutside(homeDir, path string) bool {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return !errors.Is(err, fs.ErrNotExist)
	}
	home, err := filepath.EvalSymlinks(homeDir)
	return err != nil || !harness.IsWithinRoot(home, resolved)
}

func packOAuthTarGz(homeDir string) ([]byte, error) {
	if _, err := os.Stat(homeDir); err != nil {
		return nil, fmt.Errorf("stat %s: %w", homeDir, err)
	}

	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)

	fileCount := 0
	walkErr := filepath.WalkDir(homeDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		rel, err := filepath.Rel(homeDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if shouldSkipOAuthArchivePath(rel) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		info, err := os.Lstat(path)
		if err != nil {
			return err
		}

		slashRel := filepath.ToSlash(rel)
		if info.IsDir() {
			hdr := &tar.Header{
				Name:     strings.TrimSuffix(slashRel, "/") + "/",
				Mode:     int64(info.Mode().Perm() | 0o700),
				Typeflag: tar.TypeDir,
				ModTime:  info.ModTime(),
			}
			return tw.WriteHeader(hdr)
		}

		if info.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			// seed-home refuses a bundle with a link that leads out of
			// the home, and what such a link points at is not in the
			// bundle anyway.
			if harness.ValidateSymlinkTarget(homeDir, path, target) != nil || leadsOutside(homeDir, path) {
				fmt.Fprintf(os.Stderr, "skipping %s: a link to outside %s\n", slashRel, homeDir)
				return nil
			}
			hdr := &tar.Header{
				Name:     slashRel,
				Mode:     0o777,
				Typeflag: tar.TypeSymlink,
				Linkname: target,
				ModTime:  info.ModTime(),
			}
			return tw.WriteHeader(hdr)
		}

		if !info.Mode().IsRegular() {
			return nil
		}

		hdr := &tar.Header{
			Name:     slashRel,
			Mode:     int64(info.Mode().Perm() | 0o600),
			Size:     info.Size(),
			Typeflag: tar.TypeReg,
			ModTime:  info.ModTime(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}

		f, err := os.Open(path)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(tw, f)
		closeErr := f.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}

		fileCount++
		return nil
	})
	if walkErr != nil {
		_ = tw.Close()
		_ = gzw.Close()
		return nil, fmt.Errorf("walk %s: %w", homeDir, walkErr)
	}

	if err := tw.Close(); err != nil {
		_ = gzw.Close()
		return nil, fmt.Errorf("finalize tar writer: %w", err)
	}
	if err := gzw.Close(); err != nil {
		return nil, fmt.Errorf("finalize gzip writer: %w", err)
	}

	if fileCount == 0 {
		return nil, fmt.Errorf("no credential or configuration files found under %s", homeDir)
	}
	if buf.Len() > maxSecretArchiveBytes {
		return nil, fmt.Errorf("packed OAuth archive (%d bytes) exceeds maximum allowed size (%d bytes)", buf.Len(), maxSecretArchiveBytes)
	}

	return buf.Bytes(), nil
}

func upsertOAuthSecret(
	ctx context.Context,
	client *http.Client,
	apiServer string,
	bearerToken string,
	namespace string,
	secretName string,
	tarGz []byte,
) error {
	encoded := base64.StdEncoding.EncodeToString(tarGz)
	baseURL := strings.TrimRight(apiServer, "/")
	nsEscaped := url.PathEscape(namespace)
	nameEscaped := url.PathEscape(secretName)

	createPayload := map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      secretName,
			"namespace": namespace,
			"labels": map[string]string{
				"app.kubernetes.io/managed-by": "agent-orchestrator",
			},
		},
		"type": "Opaque",
		"data": map[string]string{
			"oauth-seed.tar.gz": encoded,
		},
	}

	createBody, err := json.Marshal(createPayload)
	if err != nil {
		return fmt.Errorf("marshal Secret create payload: %w", err)
	}

	createURL := fmt.Sprintf("%s/api/v1/namespaces/%s/secrets", baseURL, nsEscaped)
	status, respBody, err := doK8sRequest(ctx, client, http.MethodPost, createURL, bearerToken, "application/json", createBody)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	if status != http.StatusConflict {
		return fmt.Errorf("create Secret %s/%s failed (HTTP %d): %s", namespace, secretName, status, respBody)
	}

	patchPayload := map[string]any{
		"metadata": map[string]any{
			"labels": map[string]string{
				"app.kubernetes.io/managed-by": "agent-orchestrator",
			},
		},
		"data": map[string]string{
			"oauth-seed.tar.gz": encoded,
		},
	}

	patchBody, err := json.Marshal(patchPayload)
	if err != nil {
		return fmt.Errorf("marshal Secret patch payload: %w", err)
	}

	patchURL := fmt.Sprintf("%s/api/v1/namespaces/%s/secrets/%s", baseURL, nsEscaped, nameEscaped)
	status, respBody, err = doK8sRequest(
		ctx,
		client,
		http.MethodPatch,
		patchURL,
		bearerToken,
		"application/strategic-merge-patch+json",
		patchBody,
	)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	return fmt.Errorf("patch Secret %s/%s failed (HTTP %d): %s", namespace, secretName, status, respBody)
}

func doK8sRequest(
	ctx context.Context,
	client *http.Client,
	method string,
	targetURL string,
	bearerToken string,
	contentType string,
	body []byte,
) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bytes.NewReader(body))
	if err != nil {
		return 0, "", fmt.Errorf("build %s request: %w", method, err)
	}
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return 0, "", fmt.Errorf("%s %s: %w", method, targetURL, err)
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return resp.StatusCode, strings.TrimSpace(string(respBytes)), nil
}
