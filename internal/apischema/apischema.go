// Package apischema loads the API contract in docs/api and validates JSON
// documents against it: REST bodies against openapi.yaml, and AG-UI values
// against the vendored AG-UI 1.0 schema.
package apischema

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
)

const (
	openAPIURL = "https://tars.invalid/spec/openapi.json"
	aguiURL    = "https://tars.invalid/spec/ag-ui/1.0/schema.json"
)

// Contract is the loaded API contract.
type Contract struct {
	openapi  map[string]any
	compiler *jsonschema.Compiler

	mu    sync.Mutex
	cache map[string]*jsonschema.Schema
}

// SpecDir finds docs/api by walking up from the working directory.
func SpecDir() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		candidate := filepath.Join(dir, "docs", "api")
		if _, err := os.Stat(filepath.Join(candidate, "openapi.yaml")); err == nil {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("docs/api/openapi.yaml not found in any parent directory")
		}
		dir = parent
	}
}

// Load reads openapi.yaml and ag-ui/1.0/schema.json from specDir. An empty
// specDir means SpecDir().
func Load(specDir string) (*Contract, error) {
	if specDir == "" {
		var err error
		if specDir, err = SpecDir(); err != nil {
			return nil, err
		}
	}
	rawAPI, err := os.ReadFile(filepath.Join(specDir, "openapi.yaml"))
	if err != nil {
		return nil, err
	}
	var yamlDoc any
	if err := yaml.Unmarshal(rawAPI, &yamlDoc); err != nil {
		return nil, fmt.Errorf("openapi.yaml: %w", err)
	}
	apiJSON, err := json.Marshal(yamlDoc)
	if err != nil {
		return nil, fmt.Errorf("openapi.yaml: %w", err)
	}
	apiDoc, err := jsonschema.UnmarshalJSON(bytes.NewReader(apiJSON))
	if err != nil {
		return nil, err
	}
	rawAGUI, err := os.ReadFile(filepath.Join(specDir, "ag-ui", "1.0", "schema.json"))
	if err != nil {
		return nil, err
	}
	aguiDoc, err := jsonschema.UnmarshalJSON(bytes.NewReader(rawAGUI))
	if err != nil {
		return nil, err
	}

	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	c.AssertFormat()
	if err := c.AddResource(openAPIURL, apiDoc); err != nil {
		return nil, err
	}
	if err := c.AddResource(aguiURL, aguiDoc); err != nil {
		return nil, err
	}
	root, _ := apiDoc.(map[string]any)
	return &Contract{openapi: root, compiler: c, cache: map[string]*jsonschema.Schema{}}, nil
}

func (c *Contract) schema(url string) (*jsonschema.Schema, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s, ok := c.cache[url]; ok {
		return s, nil
	}
	s, err := c.compiler.Compile(url)
	if err != nil {
		return nil, err
	}
	c.cache[url] = s
	return s, nil
}

func (c *Contract) validate(url string, doc []byte) error {
	s, err := c.schema(url)
	if err != nil {
		return fmt.Errorf("compile %s: %w", url, err)
	}
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(doc))
	if err != nil {
		return fmt.Errorf("not JSON: %w", err)
	}
	return s.Validate(value)
}

// ValidateComponent validates doc against #/components/schemas/<name>.
func (c *Contract) ValidateComponent(name string, doc []byte) error {
	if err := c.validate(openAPIURL+"#/components/schemas/"+escapePointer(name), doc); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

// ValidateAGUI validates doc against a definition of the AG-UI schema, such as
// "Event", "Message" or "RunAgentInput".
func (c *Contract) ValidateAGUI(def string, doc []byte) error {
	if err := c.validate(aguiURL+"#/$defs/"+escapePointer(def), doc); err != nil {
		return fmt.Errorf("AG-UI %s: %w", def, err)
	}
	return nil
}

// Operation identifies one documented operation.
type Operation struct {
	Method string // lower case
	Path   string // template, such as /sessions/{sessionId}
	ID     string
	c      *Contract
	node   map[string]any
}

// Operations lists every operation in the document.
func (c *Contract) Operations() []Operation {
	var out []Operation
	paths, _ := c.openapi["paths"].(map[string]any)
	for path, item := range paths {
		methods, _ := item.(map[string]any)
		for method, op := range methods {
			node, ok := op.(map[string]any)
			if !ok || method == "parameters" {
				continue
			}
			id, _ := node["operationId"].(string)
			out = append(out, Operation{Method: method, Path: path, ID: id, c: c, node: node})
		}
	}
	return out
}

// Match finds the operation serving method and a concrete request path. The
// path may carry the /v1 server prefix. Where several templates fit, a literal
// segment wins over a {parameter}, as OpenAPI has it.
func (c *Contract) Match(method, requestPath string) (Operation, bool) {
	requestPath = strings.TrimPrefix(requestPath, "/v1")
	if i := strings.IndexByte(requestPath, '?'); i >= 0 {
		requestPath = requestPath[:i]
	}
	want := strings.Split(strings.Trim(requestPath, "/"), "/")
	var best Operation
	var bestKey string
	found := false
	for _, op := range c.Operations() {
		if op.Method != strings.ToLower(method) {
			continue
		}
		have := strings.Split(strings.Trim(op.Path, "/"), "/")
		if len(have) != len(want) {
			continue
		}
		match := true
		// The key orders candidates: a literal segment sorts after a
		// parameter, and the earliest segment decides.
		key := make([]byte, len(have))
		for i := range have {
			if strings.HasPrefix(have[i], "{") {
				key[i] = '0'
				continue
			}
			key[i] = '1'
			if have[i] != want[i] {
				match = false
				break
			}
		}
		if match && (!found || string(key) > bestKey) {
			best, bestKey, found = op, string(key), true
		}
	}
	return best, found
}

// ValidateResponse checks that status is documented for the operation and, for
// a JSON body, that it matches the documented schema.
func (op Operation) ValidateResponse(status int, contentType string, body []byte) error {
	response, pointer, err := op.response(status)
	if err != nil {
		return err
	}
	content, _ := response["content"].(map[string]any)
	mediaType := strings.TrimSpace(strings.SplitN(contentType, ";", 2)[0])
	if len(content) == 0 {
		return nil
	}
	if _, ok := content[mediaType]; !ok {
		return fmt.Errorf("%s %s: status %d does not document content type %q", strings.ToUpper(op.Method), op.Path, status, mediaType)
	}
	if mediaType != "application/json" {
		return nil
	}
	url := openAPIURL + pointer + "/content/" + escapePointer(mediaType) + "/schema"
	if err := op.c.validate(url, body); err != nil {
		return fmt.Errorf("%s %s → %d: %w", strings.ToUpper(op.Method), op.Path, status, err)
	}
	return nil
}

// response returns the documented response for status and the pointer to it.
func (op Operation) response(status int) (map[string]any, string, error) {
	responses, _ := op.node["responses"].(map[string]any)
	code := strconv.Itoa(status)
	raw, ok := responses[code]
	if !ok {
		return nil, "", fmt.Errorf("%s %s: status %d is not documented", strings.ToUpper(op.Method), op.Path, status)
	}
	pointer := "#/paths/" + escapePointer(op.Path) + "/" + op.Method + "/responses/" + code
	response, _ := raw.(map[string]any)
	if ref, ok := response["$ref"].(string); ok {
		pointer = ref
		response = op.c.lookup(ref)
	}
	return response, pointer, nil
}

// ValidateHeaders checks the response headers documented for status: one
// marked required must be present, and any that is present must match its
// schema.
func (op Operation) ValidateHeaders(status int, header http.Header) error {
	response, pointer, err := op.response(status)
	if err != nil {
		return err
	}
	documented, _ := response["headers"].(map[string]any)
	for name, raw := range documented {
		spec, _ := raw.(map[string]any)
		where := fmt.Sprintf("%s %s → %d: header %s", strings.ToUpper(op.Method), op.Path, status, name)
		if len(header.Values(name)) == 0 {
			if required, _ := spec["required"].(bool); required {
				return fmt.Errorf("%s is required", where)
			}
			continue
		}
		if _, ok := spec["schema"]; !ok {
			continue
		}
		value, _ := json.Marshal(header.Get(name))
		url := openAPIURL + pointer + "/headers/" + escapePointer(name) + "/schema"
		if err := op.c.validate(url, value); err != nil {
			return fmt.Errorf("%s: %w", where, err)
		}
	}
	return nil
}

// lookup resolves a local JSON pointer reference such as "#/components/responses/Error".
func (c *Contract) lookup(ref string) map[string]any {
	var cur any = c.openapi
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		part = strings.NewReplacer("~1", "/", "~0", "~").Replace(part)
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[part]
	}
	out, _ := cur.(map[string]any)
	return out
}

func escapePointer(s string) string {
	return strings.NewReplacer("~", "~0", "/", "~1").Replace(s)
}
