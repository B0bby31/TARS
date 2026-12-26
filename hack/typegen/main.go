// Command typegen generates the Go wire types in pkg/agui and pkg/api from
// docs/api/ag-ui/1.0/schema.json and docs/api/openapi.yaml.
//
// It covers the subset of JSON Schema those two documents use:
//
//   - an object (own properties plus allOf members, flattened) becomes a struct;
//   - a oneOf over object references becomes one struct holding the union of the
//     members' fields, so a value decodes without knowing its variant first;
//   - a string enum becomes a named string with constants;
//   - anything the Go type system cannot pin down becomes json.RawMessage.
//
// Run through `make generate`. The package's test fails when the output
// differs from what is committed, so a stale file cannot pass CI.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

func main() {
	root := flag.String("root", ".", "repository root")
	flag.Parse()

	files, err := Generate(*root)
	if err != nil {
		fatal(err)
	}
	for path, content := range files {
		if err := os.WriteFile(filepath.Join(*root, path), content, 0o644); err != nil {
			fatal(err)
		}
	}
}

// Generate returns the generated files, keyed by path relative to root.
func Generate(root string) (map[string][]byte, error) {
	aguiDoc := mustLoad(filepath.Join(root, "docs/api/ag-ui/1.0/schema.json"))
	apiDoc := mustLoad(filepath.Join(root, "docs/api/openapi.yaml"))

	agui := &generator{
		pkg:    "agui",
		source: "docs/api/ag-ui/1.0/schema.json",
		defs:   aguiDoc.get("$defs"),
		local:  "#/$defs/",
	}
	api := &generator{
		pkg:     "api",
		source:  "docs/api/openapi.yaml",
		defs:    apiDoc.get("components").get("schemas"),
		local:   "#/components/schemas/",
		foreign: map[string]*generator{"ag-ui/1.0/schema.json#/$defs/": agui},
		imports: []string{"github.com/b0bby31/tars/pkg/agui"},
		// RunAgentRequest is agui.RunAgentInput plus constraints a type cannot carry.
		skip: map[string]bool{"RunAgentRequest": true},
	}

	files := map[string][]byte{}
	for _, g := range []*generator{agui, api} {
		out, err := g.generate()
		if err != nil {
			return nil, err
		}
		files[filepath.Join("pkg", g.pkg, "types_gen.go")] = out
	}
	return files, nil
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "typegen:", err)
	os.Exit(1)
}

// ---------------------------------------------------------------------------
// Ordered schema documents
// ---------------------------------------------------------------------------

// node is a JSON value that keeps object key order, so output is stable.
type node struct {
	keys   []string
	fields map[string]*node
	items  []*node
	scalar any
	isMap  bool
	isSeq  bool
}

func mustLoad(path string) *node {
	raw, err := os.ReadFile(path)
	if err != nil {
		fatal(err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		fatal(fmt.Errorf("%s: %w", path, err))
	}
	return fromYAML(doc.Content[0])
}

func fromYAML(y *yaml.Node) *node {
	switch y.Kind {
	case yaml.MappingNode:
		n := &node{isMap: true, fields: map[string]*node{}}
		for i := 0; i+1 < len(y.Content); i += 2 {
			key := y.Content[i].Value
			n.keys = append(n.keys, key)
			n.fields[key] = fromYAML(y.Content[i+1])
		}
		return n
	case yaml.SequenceNode:
		n := &node{isSeq: true}
		for _, c := range y.Content {
			n.items = append(n.items, fromYAML(c))
		}
		return n
	case yaml.AliasNode:
		return fromYAML(y.Alias)
	default:
		var v any
		_ = y.Decode(&v)
		return &node{scalar: v}
	}
}

func (n *node) get(key string) *node {
	if n == nil || !n.isMap {
		return nil
	}
	return n.fields[key]
}

func (n *node) has(key string) bool { return n.get(key) != nil }

func (n *node) str(key string) string {
	if c := n.get(key); c != nil {
		if s, ok := c.scalar.(string); ok {
			return s
		}
	}
	return ""
}

// strs returns a string or a list of strings as a list.
func (n *node) strs(key string) []string {
	c := n.get(key)
	if c == nil {
		return nil
	}
	if c.isSeq {
		var out []string
		for _, it := range c.items {
			if s, ok := it.scalar.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	if s, ok := c.scalar.(string); ok {
		return []string{s}
	}
	return nil
}

func (n *node) list(key string) []*node {
	if c := n.get(key); c != nil && c.isSeq {
		return c.items
	}
	return nil
}

// ---------------------------------------------------------------------------
// Generator
// ---------------------------------------------------------------------------

type generator struct {
	pkg     string
	source  string
	defs    *node
	local   string                // $ref prefix for this document's definitions
	foreign map[string]*generator // $ref prefix → generator of another document
	imports []string
	skip    map[string]bool

	out     bytes.Buffer
	pending []pendingStruct // inline objects discovered while emitting
	emitted map[string]bool
}

type pendingStruct struct {
	name   string
	schema *node
}

// goType describes how a schema is spelled in Go.
type goType struct {
	name string // Go type expression
	base string // "string" for named string types, so unions can merge them
	// pointer is true for types that are referred to by pointer when optional.
	structLike bool
	nullable   bool
	// list and dict mark slices and maps, including named list types, whose nil
	// value encodes as null rather than [] or {}.
	list, dict bool
}

type field struct {
	json     string
	schema   *node
	required bool
	constVal string // Go literal of the property's const, if it has one
}

func (g *generator) generate() ([]byte, error) {
	g.emitted = map[string]bool{}
	g.out.Reset()
	fmt.Fprintf(&g.out, "// Code generated by hack/typegen from %s; DO NOT EDIT.\n\n", g.source)
	fmt.Fprintf(&g.out, "package %s\n\n", g.pkg)
	fmt.Fprintf(&g.out, "import (\n\t\"encoding/json\"\n")
	for _, imp := range g.imports {
		fmt.Fprintf(&g.out, "\n\t%q\n", imp)
	}
	fmt.Fprintf(&g.out, ")\n\nvar _ json.RawMessage\n\n")

	for _, name := range g.defs.keys {
		if g.skip[name] {
			continue
		}
		g.emitDef(name, g.defs.get(name))
	}
	for len(g.pending) > 0 {
		p := g.pending[0]
		g.pending = g.pending[1:]
		g.emitStruct(p.name, p.schema)
	}

	formatted, err := format.Source(g.out.Bytes())
	if err != nil {
		return g.out.Bytes(), fmt.Errorf("%s: gofmt: %w", g.pkg, err)
	}
	return formatted, nil
}

func (g *generator) emitDef(name string, s *node) {
	goName := exported(name)
	switch g.kind(s) {
	case kindAlias, kindScalar, kindMap:
		// Referenced by its underlying type; nothing to emit.
	case kindEnum:
		fmt.Fprintf(&g.out, "// %s is a string enumeration.\ntype %s string\n\nconst (\n", goName, goName)
		for _, v := range enumValues(s) {
			fmt.Fprintf(&g.out, "\t%s%s %s = %q\n", goName, constSuffix(v), goName, v)
		}
		fmt.Fprintf(&g.out, ")\n\n")
	case kindStruct:
		g.emitStruct(goName, s)
	case kindUnion:
		g.emitUnion(goName, s)
	case kindArray:
		fmt.Fprintf(&g.out, "// %s is a list.\ntype %s = []%s\n\n", goName, goName, g.typeOf(s.get("items"), goName+"Item").name)
	case kindAny:
		fmt.Fprintf(&g.out, "// %s is any JSON value.\ntype %s = json.RawMessage\n\n", goName, goName)
	}
}

type schemaKind int

const (
	kindAny schemaKind = iota
	kindAlias
	kindScalar
	kindEnum
	kindStruct
	kindUnion
	kindArray
	kindMap
)

func (g *generator) kind(s *node) schemaKind {
	if s == nil || !s.isMap {
		return kindAny
	}
	if len(enumValues(s)) > 0 {
		return kindEnum
	}
	if s.has("properties") || s.has("allOf") {
		return kindStruct
	}
	if s.has("$ref") {
		return kindAlias
	}
	if members := s.list("oneOf"); len(members) > 0 {
		allRefs := true
		for _, m := range members {
			if !m.has("$ref") {
				allRefs = false
			}
		}
		if allRefs {
			return kindUnion
		}
		return kindAny
	}
	types := nonNull(s.strs("type"))
	if len(types) != 1 {
		return kindAny
	}
	switch types[0] {
	case "array":
		return kindArray
	case "object":
		return kindMap
	default:
		return kindScalar
	}
}

func nonNull(types []string) []string {
	var out []string
	for _, t := range types {
		if t != "null" {
			out = append(out, t)
		}
	}
	return out
}

func hasNull(types []string) bool {
	for _, t := range types {
		if t == "null" {
			return true
		}
	}
	return false
}

// enumValues returns the values of a string enum, written as `enum` or as a
// oneOf of string constants.
func enumValues(s *node) []string {
	if vals := s.strs("enum"); len(vals) > 0 && !s.has("properties") {
		return vals
	}
	return nil
}

// resolve follows a $ref to its generator, definition name and schema.
func (g *generator) resolve(ref string) (*generator, string, *node) {
	if strings.HasPrefix(ref, g.local) {
		name := strings.TrimPrefix(ref, g.local)
		return g, name, g.defs.get(name)
	}
	for prefix, other := range g.foreign {
		if strings.HasPrefix(ref, prefix) {
			name := strings.TrimPrefix(ref, prefix)
			return other, name, other.defs.get(name)
		}
	}
	fatal(fmt.Errorf("%s: unresolved $ref %q", g.pkg, ref))
	return nil, "", nil
}

// typeOf spells a schema as a Go type. hint names an inline object.
func (g *generator) typeOf(s *node, hint string) goType {
	if s == nil || !s.isMap || len(s.keys) == 0 {
		return goType{name: "json.RawMessage"}
	}
	if ref := s.str("$ref"); ref != "" {
		owner, name, target := g.resolve(ref)
		null := hasNull(target.strs("type"))
		switch owner.kind(target) {
		case kindAlias, kindScalar:
			return owner.qualify(g, owner.typeOf(target, exported(name)))
		case kindAny:
			return goType{name: "json.RawMessage"}
		case kindMap:
			return goType{name: "map[string]any", dict: true, nullable: null}
		case kindEnum:
			return owner.qualify(g, goType{name: exported(name), base: "string", nullable: null})
		case kindArray:
			return owner.qualify(g, goType{name: exported(name), list: true, nullable: null})
		default:
			t := goType{name: exported(name), structLike: true, nullable: null}
			return owner.qualify(g, t)
		}
	}
	if any := s.list("anyOf"); len(any) > 0 {
		// The only anyOf shape in use is "X or null".
		var inner *node
		null := false
		for _, m := range any {
			if hasNull(m.strs("type")) && len(m.keys) == 1 {
				null = true
			} else {
				inner = m
			}
		}
		if inner != nil && len(any) <= 2 {
			t := g.typeOf(inner, hint)
			t.nullable = t.nullable || null
			return t
		}
		return goType{name: "json.RawMessage"}
	}
	if s.has("oneOf") || s.has("not") {
		return goType{name: "json.RawMessage"}
	}
	if c := s.get("const"); c != nil && len(s.strs("type")) == 0 {
		if _, isBool := c.scalar.(bool); isBool {
			return goType{name: "bool"}
		}
		return goType{name: "string", base: "string"}
	}
	if len(enumValues(s)) > 0 {
		return goType{name: "string", base: "string"}
	}
	types := s.strs("type")
	null := hasNull(types)
	types = nonNull(types)
	if len(types) != 1 {
		return goType{name: "json.RawMessage"}
	}
	switch types[0] {
	case "string":
		return goType{name: "string", base: "string", nullable: null}
	case "integer":
		return goType{name: "int64", nullable: null}
	case "number":
		return goType{name: "float64", nullable: null}
	case "boolean":
		return goType{name: "bool", nullable: null}
	case "array":
		return goType{name: "[]" + g.typeOf(s.get("items"), hint+"Item").name, list: true, nullable: null}
	case "object":
		if s.has("properties") {
			g.pending = append(g.pending, pendingStruct{name: hint, schema: s})
			return goType{name: hint, structLike: true, nullable: null}
		}
		return goType{name: "map[string]any", dict: true, nullable: null}
	}
	return goType{name: "json.RawMessage"}
}

// qualify prefixes a type owned by g when it is used from another package.
func (g *generator) qualify(user *generator, t goType) goType {
	if g == user || !isLocalName(t.name) {
		return t
	}
	prefix := ""
	name := t.name
	for strings.HasPrefix(name, "[]") {
		prefix += "[]"
		name = name[2:]
	}
	if !isLocalName(name) {
		return t
	}
	t.name = prefix + g.pkg + "." + name
	return t
}

func isLocalName(name string) bool {
	name = strings.TrimLeft(name, "[]")
	if name == "" || strings.Contains(name, ".") || strings.HasPrefix(name, "map[") {
		return false
	}
	switch name {
	case "string", "int64", "float64", "bool":
		return false
	}
	return true
}

// fields flattens a schema's own properties and those of its allOf members.
// Later declarations refine earlier ones, as JSON Schema's conjunction does.
func (g *generator) fields(s *node) []field {
	var out []field
	index := map[string]int{}
	add := func(f field) {
		if i, ok := index[f.json]; ok {
			if f.required {
				out[i].required = true
			}
			if f.constVal != "" {
				out[i].constVal = f.constVal
			}
			// A member that only narrows a property (a const, say) keeps the
			// type declared where the property was introduced.
			if g.kind(f.schema) != kindAny && !f.schema.has("const") {
				out[i].schema = f.schema
			}
			return
		}
		index[f.json] = len(out)
		out = append(out, f)
	}
	var walk func(s *node, owner *generator)
	walk = func(s *node, owner *generator) {
		for _, m := range s.list("allOf") {
			if ref := m.str("$ref"); ref != "" {
				o, _, target := owner.resolve(ref)
				walk(target, o)
			} else {
				walk(m, owner)
			}
		}
		required := map[string]bool{}
		for _, r := range s.strs("required") {
			required[r] = true
		}
		if props := s.get("properties"); props != nil {
			for _, key := range props.keys {
				p := props.get(key)
				f := field{json: key, schema: p, required: required[key]}
				if c := p.get("const"); c != nil {
					switch v := c.scalar.(type) {
					case string:
						f.constVal = strconv.Quote(v)
					case bool:
						f.constVal = strconv.FormatBool(v)
					}
				}
				add(f)
			}
		}
		for r := range required {
			if i, ok := index[r]; ok {
				out[i].required = true
			}
		}
	}
	walk(s, g)
	return out
}

func (g *generator) emitStruct(name string, s *node) {
	if g.emitted[name] {
		return
	}
	g.emitted[name] = true

	fields := g.fields(s)
	type line struct {
		goName, typ, tag string
		constVal         string
		empty            string // literal a nil required list or map is encoded as
	}
	var lines []line
	for _, f := range fields {
		t := g.typeOf(f.schema, name+exported(f.json))
		l := line{goName: exported(f.json), constVal: f.constVal}
		l.typ, l.tag = fieldSpelling(t, f.required)
		l.tag = fmt.Sprintf(l.tag, f.json)
		if f.required {
			l.empty = emptyOf(t, false)
		}
		lines = append(lines, l)
	}

	fmt.Fprintf(&g.out, "// %s is generated from the schema of the same name.\ntype %s struct {\n", name, name)
	for _, l := range lines {
		fmt.Fprintf(&g.out, "\t%s %s `json:\"%s\"`\n", l.goName, l.typ, l.tag)
	}
	fmt.Fprintf(&g.out, "}\n\n")

	// Constants and required lists and maps are enforced when marshalling, so a
	// value built field by field still satisfies the schema.
	var fixes []string
	for _, l := range lines {
		switch {
		case l.constVal == "":
		case strings.HasPrefix(l.typ, "*"):
			// An optional constant stays absent when unset.
			fixes = append(fixes, fmt.Sprintf("if p.%s != nil {\n\t\tc := %s(%s)\n\t\tp.%s = &c\n\t}", l.goName, l.typ[1:], l.constVal, l.goName))
		default:
			fixes = append(fixes, fmt.Sprintf("p.%s = %s", l.goName, l.constVal))
		}
		if l.empty != "" {
			fixes = append(fixes, fmt.Sprintf("if p.%s == nil {\n\t\tp.%s = %s\n\t}", l.goName, l.goName, l.empty))
		}
	}
	if len(fixes) > 0 {
		fmt.Fprintf(&g.out, "// MarshalJSON fills constant fields and encodes required lists and maps as [] and {}.\n")
		fmt.Fprintf(&g.out, "func (v %s) MarshalJSON() ([]byte, error) {\n\ttype plain %s\n\tp := plain(v)\n", name, name)
		for _, fix := range fixes {
			fmt.Fprintf(&g.out, "\t%s\n", fix)
		}
		fmt.Fprintf(&g.out, "\treturn json.Marshal(p)\n}\n\n")
	}
}

// fieldSpelling picks the Go type and JSON tag for a struct field.
func fieldSpelling(t goType, required bool) (typ, tag string) {
	switch {
	case t.nullable:
		// Nullable fields are always written, as null when unset.
		typ = "*" + t.name
		if isRefLike(t) {
			typ = t.name
		}
		return typ, "%s"
	case required:
		return t.name, "%s"
	case t.structLike, t.name == "int64", t.name == "float64", t.name == "bool":
		// Optional scalars are pointers so that zero and absent stay distinct.
		return "*" + t.name, "%s,omitempty"
	default:
		return t.name, "%s,omitempty"
	}
}

func isRefLike(t goType) bool {
	return t.list || t.dict || t.name == "json.RawMessage"
}

// emitUnion writes one struct that can hold any member of a oneOf.
func (g *generator) emitUnion(name string, s *node) {
	if g.emitted[name] {
		return
	}
	g.emitted[name] = true

	type merged struct {
		json     string
		typ      goType
		count    int
		required int
		conflict bool
	}
	var order []string
	byName := map[string]*merged{}
	members := s.list("oneOf")
	memberFields := make([][]field, len(members))
	for i, m := range members {
		owner, memberName, target := g.resolve(m.str("$ref"))
		memberFields[i] = owner.fields(target)
		for _, f := range memberFields[i] {
			t := owner.qualify(g, owner.typeOf(f.schema, exported(memberName)+exported(f.json)))
			cur, ok := byName[f.json]
			if !ok {
				cur = &merged{json: f.json, typ: t}
				byName[f.json] = cur
				order = append(order, f.json)
			} else if cur.typ.name != t.name {
				if cur.typ.base == "string" && t.base == "string" {
					cur.typ = goType{name: "string", base: "string", nullable: cur.typ.nullable || t.nullable}
				} else {
					cur.conflict = true
				}
			}
			cur.count++
			if f.required {
				cur.required++
			}
		}
	}

	fmt.Fprintf(&g.out, "// %s holds any member of the %s union: the fields of every variant, of\n// which a given value uses those its discriminator selects.\ntype %s struct {\n", name, name, name)
	for _, key := range order {
		m := byName[key]
		t := m.typ
		if m.conflict {
			t = goType{name: "json.RawMessage"}
		}
		typ, tag := fieldSpelling(t, m.required == len(members))
		if t.nullable && m.count < len(members) {
			// Written as null only by the variants that have it; see MarshalJSON.
			tag += ",omitempty"
		}
		if emptyOf(m.typ, m.conflict) != "" && m.required > 0 {
			// Some variant requires this list or map, so only nil is left out:
			// omitempty would drop a required [] or {} as well.
			tag = strings.Replace(tag, ",omitempty", ",omitzero", 1)
		}
		fmt.Fprintf(&g.out, "\t%s %s `json:\"%s\"`\n", exported(key), typ, fmt.Sprintf(tag, key))
	}
	fmt.Fprintf(&g.out, "}\n\n")

	// The discriminator is the property every member pins to a constant. With
	// it, a value carries what its variant's own struct would write, and no
	// more: the fields the variant declares, its required lists and maps as []
	// and {}, and its nullable fields as null.
	disc := ""
	for _, key := range order {
		pinned := 0
		for _, fs := range memberFields {
			for _, f := range fs {
				if f.json == key && f.constVal != "" {
					pinned++
				}
			}
		}
		if pinned == len(members) {
			disc = key
			break
		}
	}
	if disc == "" {
		return
	}
	// Members that share a discriminator value cannot be told apart: such a
	// value may carry the fields of any of them.
	type variant struct {
		val    string
		fields []field
		has    map[string]bool
	}
	var variants []*variant
	byVal := map[string]*variant{}
	for _, fs := range memberFields {
		val := ""
		for _, f := range fs {
			if f.json == disc {
				val = f.constVal
			}
		}
		vr := byVal[val]
		if vr == nil {
			vr = &variant{val: val, has: map[string]bool{}}
			byVal[val] = vr
			variants = append(variants, vr)
		}
		for _, f := range fs {
			if !vr.has[f.json] {
				vr.has[f.json] = true
				vr.fields = append(vr.fields, f)
			}
		}
	}
	var cases []string
	nulls := false
	for _, vr := range variants {
		var fixes []string
		for _, f := range vr.fields {
			m := byName[f.json]
			goName := exported(f.json)
			if empty := emptyOf(m.typ, m.conflict); empty != "" && f.required {
				fixes = append(fixes, fmt.Sprintf("\t\tif p.%s == nil {\n\t\t\tp.%s = %s\n\t\t}\n", goName, goName, empty))
			}
			if m.typ.nullable && !m.conflict && m.count < len(members) {
				nulls = true
				fixes = append(fixes, fmt.Sprintf("\t\tif p.%s == nil {\n\t\t\tnulls = append(nulls, %q)\n\t\t}\n", goName, f.json))
			}
		}
		// The fields of the other variants are left behind, whatever they hold.
		var keep []string
		for _, key := range order {
			if vr.has[key] {
				keep = append(keep, fmt.Sprintf("%s: v.%s", exported(key), exported(key)))
			}
		}
		selected := ""
		if len(keep) < len(order) {
			selected = fmt.Sprintf("\t\tp = plain{%s}\n", strings.Join(keep, ", "))
		}
		if selected != "" || len(fixes) > 0 {
			cases = append(cases, fmt.Sprintf("\tcase %s:\n%s%s", vr.val, selected, strings.Join(fixes, "")))
		}
	}
	if len(cases) == 0 {
		return
	}
	fmt.Fprintf(&g.out, "// MarshalJSON writes what the value's variant calls for: the fields it\n// declares and no other variant's, required lists and maps as [] and {}, and\n// its nullable fields as null when unset. A value whose discriminator names no\n// variant is written as it is.\n")
	fmt.Fprintf(&g.out, "func (v %s) MarshalJSON() ([]byte, error) {\n\ttype plain %s\n\tp := plain(v)\n", name, name)
	if nulls {
		fmt.Fprintf(&g.out, "\tvar nulls []string\n")
	}
	fmt.Fprintf(&g.out, "\tswitch v.%s {\n%s\t}\n", exported(disc), strings.Join(cases, ""))
	if !nulls {
		fmt.Fprintf(&g.out, "\treturn json.Marshal(p)\n}\n\n")
		return
	}
	// The discriminator is always written, so the object is never empty.
	fmt.Fprintf(&g.out, "\tb, err := json.Marshal(p)\n\tif err != nil {\n\t\treturn nil, err\n\t}\n")
	fmt.Fprintf(&g.out, "\tfor _, key := range nulls {\n\t\tb = append(b[:len(b)-1], `,\"`+key+`\":null}`...)\n\t}\n\treturn b, nil\n}\n\n")
}

// emptyOf returns the literal of the empty list or map of a field's type, or
// "" when the field is neither or may be null.
func emptyOf(t goType, conflict bool) string {
	if conflict || t.nullable || !(t.list || t.dict) {
		return ""
	}
	return t.name + "{}"
}

// ---------------------------------------------------------------------------
// Naming
// ---------------------------------------------------------------------------

var initialisms = map[string]string{"Id": "ID", "Url": "URL", "Ttl": "TTL", "Sha256": "SHA256", "Api": "API"}

// exported turns a camelCase or PascalCase schema name into a Go identifier.
func exported(name string) string {
	if name == "" {
		return ""
	}
	name = strings.TrimLeft(name, "$_")
	words := splitCamel(strings.ToUpper(name[:1]) + name[1:])
	for i, w := range words {
		if rep, ok := initialisms[w]; ok {
			words[i] = rep
		}
	}
	return strings.Join(words, "")
}

func splitCamel(s string) []string {
	var words []string
	start := 0
	for i := 1; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' && !(s[i-1] >= 'A' && s[i-1] <= 'Z') {
			words = append(words, s[start:i])
			start = i
		}
	}
	return append(words, s[start:])
}

// constSuffix turns an enum value such as "TEXT_MESSAGE_START", "git_remote"
// or "tool-call" into "TextMessageStart", "GitRemote", "ToolCall".
func constSuffix(v string) string {
	parts := strings.FieldsFunc(v, func(r rune) bool { return r == '_' || r == '-' || r == '.' || r == ' ' })
	for i, p := range parts {
		parts[i] = strings.ToUpper(p[:1]) + strings.ToLower(p[1:])
	}
	return strings.Join(parts, "")
}
