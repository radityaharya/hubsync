package syncconf_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"hubsync/internal/syncconf"
)

func loadSyncSchema(t *testing.T) map[string]any {
	t.Helper()
	path := filepath.Join("..", "..", "docs", "sync.schema.json")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var root map[string]any
	if err := json.Unmarshal(b, &root); err != nil {
		t.Fatalf("parse %s as JSON: %v", path, err)
	}
	return root
}

func schemaLookup(t *testing.T, root map[string]any, path ...string) map[string]any {
	t.Helper()
	cur := any(root)
	for i, key := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			t.Fatalf("schema path %v: step %d (%q) is not an object", path, i, key)
		}
		cur, ok = m[key]
		if !ok {
			t.Fatalf("schema path %v: missing key %q", path, key)
		}
	}
	m, ok := cur.(map[string]any)
	if !ok {
		t.Fatalf("schema path %v is not an object", path)
	}
	return m
}

func yamlTags(typ reflect.Type) map[string]reflect.Type {
	out := make(map[string]reflect.Type)
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		tag := f.Tag.Get("yaml")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if name == "" {
			name = strings.ToLower(f.Name)
		}
		out[name] = f.Type
	}
	return out
}

func jsonTypeOfGOType(typ reflect.Type) string {
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	switch typ.Kind() {
	case reflect.String:
		return "string"
	case reflect.Bool:
		return "boolean"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "integer"
	case reflect.Float32, reflect.Float64:
		return "number"
	case reflect.Slice, reflect.Array:
		return "array"
	case reflect.Map, reflect.Struct:
		return "object"
	default:
		return ""
	}
}

func sortedStrings[T ~string](items []T) []string {
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = string(item)
	}
	sort.Strings(out)
	return out
}

// TestSyncConf_SchemaJSON_Parses checks (a): the schema file is valid JSON
// parsed with encoding/json only and declares JSON Schema draft 2020-12.
func TestSyncConf_SchemaJSON_Parses(t *testing.T) {
	root := loadSyncSchema(t)
	if got, want := root["$schema"], "https://json-schema.org/draft/2020-12/schema"; got != want {
		t.Errorf("$schema = %v, want %s", got, want)
	}
	if got := root["type"]; got != "object" {
		t.Errorf("top-level type = %v, want object", got)
	}
	if got := root["additionalProperties"]; got != false {
		t.Errorf("top-level additionalProperties = %v, want false", got)
	}
}

// TestSyncConf_SchemaJSON_KeysMatchParser checks (b): every key the Go parser
// accepts appears in the schema and every schema property exists in the Go
// struct's yaml tags, with matching types, required keys and closed objects.
func TestSyncConf_SchemaJSON_KeysMatchParser(t *testing.T) {
	root := loadSyncSchema(t)
	tests := []struct {
		name     string
		typ      reflect.Type
		path     []string
		required []string
	}{
		{
			name:     "File",
			typ:      reflect.TypeOf(syncconf.File{}),
			path:     []string{"properties"},
			required: []string{"version"},
		},
		{
			name: "ChannelSpec",
			typ:  reflect.TypeOf(syncconf.ChannelSpec{}),
			path: []string{"$defs", "channel", "properties"},
		},
		{
			name:     "TableSpec",
			typ:      reflect.TypeOf(syncconf.TableSpec{}),
			path:     []string{"$defs", "table", "properties"},
			required: []string{"channel"},
		},
		{
			name:     "RouteSpec",
			typ:      reflect.TypeOf(syncconf.RouteSpec{}),
			path:     []string{"$defs", "route", "properties"},
			required: []string{"flows", "tables"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			props := schemaLookup(t, root, tt.path...)
			tags := yamlTags(tt.typ)

			var schemaKeys []string
			for key := range props {
				schemaKeys = append(schemaKeys, key)
			}
			goKeys := make([]string, 0, len(tags))
			for key := range tags {
				goKeys = append(goKeys, key)
			}
			if !slices.Equal(sortedStrings(schemaKeys), sortedStrings(goKeys)) {
				t.Fatalf("schema keys = %v, Go yaml tags = %v", sortedStrings(schemaKeys), sortedStrings(goKeys))
			}

			for key, goType := range tags {
				t.Run(key, func(t *testing.T) {
					prop, ok := props[key].(map[string]any)
					if !ok {
						t.Fatalf("schema property %q is not an object", key)
					}
					wantType := jsonTypeOfGOType(goType)
					if got := prop["type"]; got != wantType {
						t.Errorf("schema property %q type = %v, want %s (Go %s)", key, got, wantType, goType)
					}
				})
			}

			objPath := tt.path[:len(tt.path)-1]
			var parent map[string]any
			if len(objPath) == 0 {
				parent = root
			} else {
				parent = schemaLookup(t, root, objPath...)
			}
			if got := parent["additionalProperties"]; got != false {
				t.Errorf("%s additionalProperties = %v, want false (unknown fields are rejected)", tt.name, got)
			}

			var gotRequired []string
			if raw, ok := parent["required"]; ok {
				arr, ok := raw.([]any)
				if !ok {
					t.Fatalf("%s required is not an array: %T", tt.name, raw)
				}
				for _, v := range arr {
					s, ok := v.(string)
					if !ok {
						t.Fatalf("%s required contains non-string %v", tt.name, v)
					}
					gotRequired = append(gotRequired, s)
				}
			}
			if !slices.Equal(sortedStrings(gotRequired), sortedStrings(tt.required)) {
				t.Errorf("%s required = %v, want %v", tt.name, gotRequired, tt.required)
			}
		})
	}
}

// TestSyncConf_SchemaJSON_Enums checks the enums and patterns the parser
// enforces so the schema stays in step with Validate.
func TestSyncConf_SchemaJSON_Enums(t *testing.T) {
	root := loadSyncSchema(t)

	if got := schemaLookup(t, root, "properties", "version")["const"]; got != float64(1) {
		t.Errorf("version const = %v, want 1", got)
	}

	capture := schemaLookup(t, root, "$defs", "table", "properties", "capture")
	if got, want := enumStrings(t, capture["enum"]), []string{"row", "statement"}; !slices.Equal(got, want) {
		t.Errorf("capture enum = %v, want %v", got, want)
	}

	flow := schemaLookup(t, root, "$defs", "flow")
	if got, want := enumStrings(t, flow["enum"]), []string{"hub->store", "store->hub", "store->store"}; !slices.Equal(got, want) {
		t.Errorf("flow enum = %v, want %v", got, want)
	}

	for _, tc := range []struct {
		name    string
		obj     map[string]any
		pattern string
		valid   []string
		invalid []string
	}{
		{
			name:    "channelName",
			obj:     schemaLookup(t, root, "$defs", "channelName"),
			pattern: "",
			valid:   []string{"catalog", "trading_1"},
			invalid: []string{"Catalog", "1trading", "a-b", ""},
		},
		{
			name:    "tableName",
			obj:     schemaLookup(t, root, "$defs", "tableName"),
			pattern: "",
			valid:   []string{"public.sale", "app.order", "public.Mixed Case", "select.user"},
			invalid: []string{"sale", "a.b.c", `app."order"`, ".sale", "sale."},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, ok := tc.obj["pattern"].(string)
			if !ok {
				t.Fatalf("%s pattern missing or not a string", tc.name)
			}
			re, err := regexp.Compile(raw)
			if err != nil {
				t.Fatalf("%s pattern %q does not compile: %v", tc.name, raw, err)
			}
			for _, s := range tc.valid {
				if !re.MatchString(s) {
					t.Errorf("%s pattern %q rejects valid %q", tc.name, raw, s)
				}
			}
			for _, s := range tc.invalid {
				if re.MatchString(s) {
					t.Errorf("%s pattern %q accepts invalid %q", tc.name, raw, s)
				}
			}
		})
	}
}

func enumStrings(t *testing.T, raw any) []string {
	t.Helper()
	arr, ok := raw.([]any)
	if !ok {
		t.Fatalf("enum is not an array: %T", raw)
	}
	out := make([]string, 0, len(arr))
	for _, v := range arr {
		s, ok := v.(string)
		if !ok {
			t.Fatalf("enum contains non-string %v", v)
		}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// TestSyncConf_SchemaJSON_DeploySyncYAML checks (c): every key in
// deploy/sync.yaml is described by the schema and the file parses.
func TestSyncConf_SchemaJSON_DeploySyncYAML(t *testing.T) {
	root := loadSyncSchema(t)
	path := filepath.Join("..", "..", "deploy", "sync.yaml")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if _, err := syncconf.Parse(b); err != nil {
		t.Fatalf("deploy/sync.yaml does not parse: %v", err)
	}

	var doc yaml.Node
	if err := yaml.Unmarshal(b, &doc); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		t.Fatalf("%s: root is not a mapping", path)
	}
	rootNode := doc.Content[0]

	topProps := schemaLookup(t, root, "properties")
	channelProps := schemaLookup(t, root, "$defs", "channel", "properties")
	tableProps := schemaLookup(t, root, "$defs", "table", "properties")
	routeProps := schemaLookup(t, root, "$defs", "route", "properties")

	channelRE := compileSchemaPattern(t, schemaLookup(t, root, "$defs", "channelName"))
	tableRE := compileSchemaPattern(t, schemaLookup(t, root, "$defs", "tableName"))

	checkMappingKeys := func(t *testing.T, where string, node *yaml.Node, props map[string]any) {
		t.Helper()
		if node.Kind != yaml.MappingNode {
			t.Fatalf("%s: expected mapping", where)
		}
		for i := 0; i+1 < len(node.Content); i += 2 {
			key := node.Content[i].Value
			if _, ok := props[key]; !ok {
				t.Errorf("%s: key %q is not described in the schema", where, key)
			}
		}
	}

	for i := 0; i+1 < len(rootNode.Content); i += 2 {
		key := rootNode.Content[i].Value
		val := rootNode.Content[i+1]
		if _, ok := topProps[key]; !ok {
			t.Errorf("deploy/sync.yaml: top-level key %q is not described in the schema", key)
			continue
		}
		switch key {
		case "channels":
			if val.Kind != yaml.MappingNode {
				t.Fatalf("deploy/sync.yaml: channels is not a mapping")
			}
			for j := 0; j+1 < len(val.Content); j += 2 {
				name := val.Content[j].Value
				if !channelRE.MatchString(name) {
					t.Errorf("deploy/sync.yaml: channel name %q does not match schema pattern", name)
				}
				checkMappingKeys(t, "channels["+name+"]", val.Content[j+1], channelProps)
			}
		case "tables":
			if val.Kind != yaml.MappingNode {
				t.Fatalf("deploy/sync.yaml: tables is not a mapping")
			}
			for j := 0; j+1 < len(val.Content); j += 2 {
				name := val.Content[j].Value
				if !tableRE.MatchString(name) {
					t.Errorf("deploy/sync.yaml: table name %q does not match schema pattern", name)
				}
				checkMappingKeys(t, "tables["+name+"]", val.Content[j+1], tableProps)
			}
		case "routes":
			if val.Kind != yaml.SequenceNode {
				t.Fatalf("deploy/sync.yaml: routes is not a sequence")
			}
			for j, item := range val.Content {
				checkMappingKeys(t, "routes["+strconv.Itoa(j)+"]", item, routeProps)
			}
		}
	}
}

func compileSchemaPattern(t *testing.T, obj map[string]any) *regexp.Regexp {
	t.Helper()
	raw, ok := obj["pattern"].(string)
	if !ok {
		t.Fatalf("schema pattern missing or not a string in %v", obj)
	}
	re, err := regexp.Compile(raw)
	if err != nil {
		t.Fatalf("compile schema pattern %q: %v", raw, err)
	}
	return re
}
