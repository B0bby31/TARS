package blob

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// S3 is a bucket of an S3-compatible store, addressed with Signature
// Version 4 query signing. It makes no request of its own except Stat.
type S3 struct {
	// Endpoint is the store as the cluster reaches it, e.g.
	// https://s3.eu-north-1.amazonaws.com or http://minio.storage.svc:9000.
	Endpoint string
	// PublicEndpoint is the store as clients reach it, when that differs.
	PublicEndpoint string
	Bucket, Region string
	AccessKeyID    string
	SecretKey      string
	// PathStyle puts the bucket in the path instead of the host name.
	PathStyle bool
	// Client makes the Stat request; nil means a client with a timeout.
	Client *http.Client
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// maxPresign is the longest a Signature Version 4 URL may be valid.
const maxPresign = 7 * 24 * time.Hour

// Validate reports what is missing.
func (s *S3) Validate() error {
	for name, v := range map[string]string{"endpoint": s.Endpoint, "bucket": s.Bucket, "region": s.Region, "access key id": s.AccessKeyID, "secret key": s.SecretKey} {
		if strings.TrimSpace(v) == "" {
			return fmt.Errorf("blob: the %s is not set", name)
		}
	}
	for _, e := range []string{s.Endpoint, s.PublicEndpoint} {
		if e == "" {
			continue
		}
		u, err := url.Parse(e)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.RawQuery != "" || strings.Trim(u.Path, "/") != "" {
			return fmt.Errorf("blob: endpoint %q must be http(s)://host[:port]", e)
		}
	}
	return nil
}

func (s *S3) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// PresignUpload implements Store.
func (s *S3) PresignUpload(key, sha256Hex string, size int64, ttl time.Duration) (Upload, error) {
	sum, err := hex.DecodeString(sha256Hex)
	if err != nil || len(sum) != sha256.Size {
		return Upload{}, errors.New("blob: not a SHA-256")
	}
	if size < 0 {
		return Upload{}, errors.New("blob: a negative size")
	}
	headers := map[string]string{
		// The store rejects content that does not hash to this.
		"x-amz-checksum-sha256": base64.StdEncoding.EncodeToString(sum),
		// Signed, so that the URL stores this many bytes and no more.
		"content-length": strconv.FormatInt(size, 10),
	}
	u, expires, err := s.presign(http.MethodPut, s.Endpoint, key, nil, headers, ttl)
	if err != nil {
		return Upload{}, err
	}
	return Upload{Method: http.MethodPut, URL: u, Headers: headers, ExpiresAt: expires}, nil
}

// PresignDownload implements Store.
func (s *S3) PresignDownload(key string, d Download, ttl time.Duration) (string, time.Time, error) {
	endpoint := s.PublicEndpoint
	if endpoint == "" {
		endpoint = s.Endpoint
	}
	query := url.Values{}
	if d.MimeType != "" {
		query.Set("response-content-type", d.MimeType)
	}
	disposition := "attachment"
	if d.Inline {
		disposition = "inline"
	}
	query.Set("response-content-disposition", disposition)
	if d.Name != "" {
		// A name that cannot be written is left out; the disposition stays.
		if named := mime.FormatMediaType(disposition, map[string]string{"filename": d.Name}); named != "" {
			query.Set("response-content-disposition", named)
		}
	}
	return s.presign(http.MethodGet, endpoint, key, query, nil, ttl)
}

// Stat implements Store.
func (s *S3) Stat(ctx context.Context, key string) (Object, error) {
	// Asks for the checksum the object was stored with.
	headers := map[string]string{"x-amz-checksum-mode": "ENABLED"}
	u, _, err := s.presign(http.MethodHead, s.Endpoint, key, nil, headers, time.Minute)
	if err != nil {
		return Object{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u, nil)
	if err != nil {
		return Object{}, err
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	client := s.Client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	res, err := client.Do(req)
	if err != nil {
		return Object{}, fmt.Errorf("blob: ask for the object: %w", err)
	}
	defer res.Body.Close()
	switch {
	case res.StatusCode == http.StatusNotFound:
		return Object{}, ErrNotFound
	case res.StatusCode != http.StatusOK:
		return Object{}, fmt.Errorf("blob: the store answered %s", res.Status)
	case res.ContentLength < 0:
		return Object{}, errors.New("blob: the store did not say how large the object is")
	}
	o := Object{Size: res.ContentLength}
	if checksum := res.Header.Get("x-amz-checksum-sha256"); checksum != "" {
		sum, err := base64.StdEncoding.DecodeString(checksum)
		if err != nil || len(sum) != sha256.Size {
			return Object{}, fmt.Errorf("blob: the store's checksum %q is not a SHA-256", checksum)
		}
		o.SHA256 = hex.EncodeToString(sum)
	}
	return o, nil
}

// presign signs method on key with query signing. query holds further
// parameters and headers further signed headers; the caller of the URL must
// send those headers unchanged.
func (s *S3) presign(method, endpoint, key string, query url.Values, headers map[string]string, ttl time.Duration) (string, time.Time, error) {
	if err := s.Validate(); err != nil {
		return "", time.Time{}, err
	}
	if key == "" || strings.HasPrefix(key, "/") {
		return "", time.Time{}, errors.New("blob: bad object key")
	}
	if ttl < time.Second || ttl > maxPresign {
		return "", time.Time{}, errors.New("blob: a signed URL lasts between a second and seven days")
	}
	base, err := url.Parse(endpoint)
	if err != nil {
		return "", time.Time{}, err
	}
	// A scheme's own port is not part of the Host header a client sends,
	// so it must not be part of what is signed.
	if port := base.Port(); (base.Scheme == "https" && port == "443") || (base.Scheme == "http" && port == "80") {
		base.Host = strings.TrimSuffix(base.Host, ":"+port)
	}
	host, path := base.Host, "/"+key
	if s.PathStyle {
		path = "/" + s.Bucket + path
	} else {
		host = s.Bucket + "." + host
	}
	now := s.now().UTC()
	date, stamp := now.Format("20060102"), now.Format("20060102T150405Z")
	scope := date + "/" + s.Region + "/s3/aws4_request"

	signed := map[string]string{"host": host}
	for name, value := range headers {
		signed[strings.ToLower(name)] = strings.TrimSpace(value)
	}
	names := make([]string, 0, len(signed))
	for name := range signed {
		names = append(names, name)
	}
	sort.Strings(names)
	var canonicalHeaders strings.Builder
	for _, name := range names {
		canonicalHeaders.WriteString(name + ":" + signed[name] + "\n")
	}
	signedHeaders := strings.Join(names, ";")

	params := url.Values{}
	for name, values := range query {
		params[name] = values
	}
	params.Set("X-Amz-Algorithm", "AWS4-HMAC-SHA256")
	params.Set("X-Amz-Credential", s.AccessKeyID+"/"+scope)
	params.Set("X-Amz-Date", stamp)
	params.Set("X-Amz-Expires", fmt.Sprint(int(ttl/time.Second)))
	params.Set("X-Amz-SignedHeaders", signedHeaders)
	canonicalQuery := encodeQuery(params)
	canonicalPath := encodePath(path)

	canonical := strings.Join([]string{method, canonicalPath, canonicalQuery, canonicalHeaders.String(), signedHeaders, "UNSIGNED-PAYLOAD"}, "\n")
	digest := sha256.Sum256([]byte(canonical))
	toSign := strings.Join([]string{"AWS4-HMAC-SHA256", stamp, scope, hex.EncodeToString(digest[:])}, "\n")

	key4 := hmacSHA256([]byte("AWS4"+s.SecretKey), date)
	key4 = hmacSHA256(key4, s.Region)
	key4 = hmacSHA256(key4, "s3")
	key4 = hmacSHA256(key4, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(key4, toSign))

	out := base.Scheme + "://" + host + canonicalPath + "?" + canonicalQuery + "&X-Amz-Signature=" + signature
	return out, now.Add(ttl), nil
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

// encode is the URI encoding of Signature Version 4: everything but the
// unreserved characters of RFC 3986, with upper-case hex.
func encode(s string, keepSlash bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_', c == '.', c == '~':
			b.WriteByte(c)
		case c == '/' && keepSlash:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func encodePath(p string) string { return encode(p, true) }

// encodeQuery is the canonical query string: parameters sorted by name.
func encodeQuery(v url.Values) string {
	names := make([]string, 0, len(v))
	for name := range v {
		names = append(names, name)
	}
	sort.Strings(names)
	var parts []string
	for _, name := range names {
		values := append([]string(nil), v[name]...)
		sort.Strings(values)
		for _, value := range values {
			parts = append(parts, encode(name, false)+"="+encode(value, false))
		}
	}
	return strings.Join(parts, "&")
}
