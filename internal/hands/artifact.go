package hands

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Publisher keeps a workspace file as an artifact of the session. It asks
// the orchestrator for a signed upload, sends the file straight to the
// object store, and confirms. The orchestrator never sees the bytes.
type Publisher struct {
	// URL is the orchestrator's artifact endpoint on its internal port.
	URL string
	// TokenFile holds this pod's projected service account token. It is
	// read for every request: the kubelet rotates it.
	TokenFile string
	// Client makes the requests; nil means a client with no overall
	// timeout, since an upload takes as long as it takes.
	Client *http.Client
}

// Published describes a published artifact.
type Published struct {
	ArtifactID  string `json:"artifactId"`
	Name        string `json:"name"`
	MimeType    string `json:"mimeType"`
	SizeBytes   int64  `json:"sizeBytes"`
	SHA256      string `json:"sha256"`
	DownloadURL string `json:"downloadUrl"`
}

func (p *Publisher) client() *http.Client {
	if p.Client != nil {
		return p.Client
	}
	return http.DefaultClient
}

// ask posts JSON to the orchestrator as this pod and decodes the answer.
func (p *Publisher) ask(ctx context.Context, url string, in, out any) error {
	identity, err := os.ReadFile(p.TokenFile)
	if err != nil {
		return fmt.Errorf("read the pod's token: %w", err)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(identity)))
	req.Header.Set("Content-Type", "application/json")
	res, err := p.client().Do(req)
	if err != nil {
		return fmt.Errorf("reach the orchestrator: %w", err)
	}
	defer res.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != http.StatusOK {
		return workspaceErr("the orchestrator refused the artifact (%d): %s", res.StatusCode, strings.TrimSpace(string(answer)))
	}
	return json.Unmarshal(answer, out)
}

// Publish uploads the file at rawPath, inside workspaceRoot, under name.
// An empty name is the file's own; an empty mimeType is guessed from it.
func (p *Publisher) Publish(ctx context.Context, workspaceRoot, rawPath, name, mimeType string) (Published, error) {
	target, err := ResolveWorkspacePath(workspaceRoot, rawPath)
	if err != nil {
		return Published{}, err
	}
	root, err := ResolveWorkspacePath(workspaceRoot, "")
	if err != nil {
		return Published{}, err
	}
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return Published{}, workspaceErr("file not found: %s", rawPath)
	}
	// Opened beneath the root: a link put in the path since it was resolved
	// does not lead out of the workspace.
	f, err := os.OpenInRoot(root, rel)
	if err != nil {
		return Published{}, workspaceErr("file not found: %s", rawPath)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return Published{}, workspaceErr("not a regular file: %s", rawPath)
	}
	hash := sha256.New()
	size, err := io.Copy(hash, f)
	if err != nil {
		return Published{}, fmt.Errorf("read %s: %w", rawPath, err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return Published{}, err
	}
	if name = strings.TrimSpace(name); name == "" {
		name = filepath.Base(target)
	}
	if mimeType == "" {
		mimeType = mime.TypeByExtension(strings.ToLower(filepath.Ext(name)))
	}
	out := Published{Name: name, MimeType: mimeType, SizeBytes: size, SHA256: hex.EncodeToString(hash.Sum(nil))}

	var begun struct {
		ArtifactID string `json:"artifactId"`
		Upload     struct {
			Method  string            `json:"method"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"upload"`
	}
	if err := p.ask(ctx, p.URL, out, &begun); err != nil {
		return Published{}, err
	}
	if begun.ArtifactID == "" || begun.Upload.URL == "" {
		return Published{}, fmt.Errorf("the orchestrator's answer names no upload")
	}

	// The body is a size-limited view of the file: if it grew since it was
	// hashed, the store gets what was announced and rejects it by its hash.
	var body io.Reader = io.NewSectionReader(f, 0, size)
	if size == 0 {
		// An empty body of unknown kind would be sent chunked, without the
		// Content-Length that was signed.
		body = http.NoBody
	}
	req, err := http.NewRequestWithContext(ctx, begun.Upload.Method, begun.Upload.URL, body)
	if err != nil {
		return Published{}, err
	}
	req.ContentLength = size
	for header, value := range begun.Upload.Headers {
		if strings.EqualFold(header, "Content-Length") {
			// The length is signed; it is sent as the request's own.
			if value != strconv.FormatInt(size, 10) {
				return Published{}, fmt.Errorf("the upload was signed for %s bytes, not %d", value, size)
			}
			continue
		}
		req.Header.Set(header, value)
	}
	res, err := p.client().Do(req)
	if err != nil {
		return Published{}, fmt.Errorf("upload to the object store: %w", err)
	}
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 4<<10))
	res.Body.Close()
	if res.StatusCode/100 != 2 {
		return Published{}, fmt.Errorf("the object store refused the upload (%d): %s", res.StatusCode, strings.TrimSpace(string(answer)))
	}

	var done struct {
		DownloadURL string `json:"downloadUrl"`
	}
	if err := p.ask(ctx, strings.TrimSuffix(p.URL, "/")+"/"+begun.ArtifactID+"/complete", struct{}{}, &done); err != nil {
		return Published{}, err
	}
	out.ArtifactID, out.DownloadURL = begun.ArtifactID, done.DownloadURL
	if out.MimeType == "" {
		out.MimeType = "application/octet-stream"
	}
	return out, nil
}

// PublishArtifact is the publish_artifact tool.
func (t *Tools) PublishArtifact(ctx context.Context, path, name, mimeType string) (Published, error) {
	if t.Artifacts == nil {
		return Published{}, workspaceErr("this sandbox cannot publish artifacts")
	}
	return t.Artifacts.Publish(ctx, t.cfg.WorkspaceRoot, path, name, mimeType)
}
