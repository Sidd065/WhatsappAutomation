package api

import (
	"context"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	yaml "github.com/oasdiff/yaml3"
)

// TestOpenAPISpec validates the embedded spec and checks that every API
// route is documented (and every documented operation exists).
func TestOpenAPISpec(t *testing.T) {
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromData(openAPISpec)
	if err != nil {
		t.Fatalf("parsing spec: %v", err)
	}
	if err := doc.Validate(context.Background()); err != nil {
		t.Fatalf("invalid spec: %v", err)
	}
	s, _ := newTestServer(t)
	registered := map[string]bool{}
	for _, p := range s.patterns {
		method, path, _ := strings.Cut(p, " ")
		if !strings.HasPrefix(path, "/api/") {
			continue // browser pages and the spec itself, not part of the API
		}
		registered[method+" "+path] = true
		item := doc.Paths.Find(path)
		if item == nil || item.GetOperation(method) == nil {
			t.Errorf("route %s is not documented in openapi.yaml", p)
		}
	}
	for path, item := range doc.Paths.Map() {
		for method := range item.Operations() {
			if path == "/healthz" {
				continue
			}
			if !registered[strings.ToUpper(method)+" "+path] {
				t.Errorf("documented operation %s %s has no route", method, path)
			}
		}
	}
}

// TestOpenAPIYAMLKeys catches a YAML trap: an unquoted description containing
// a comma inside {...} silently splits into extra keys.
func TestOpenAPIYAMLKeys(t *testing.T) {
	var root yaml.Node
	if err := yaml.Unmarshal(openAPISpec, &root); err != nil {
		t.Fatal(err)
	}
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				if k := n.Content[i]; strings.ContainsAny(k.Value, " ()") && !strings.HasPrefix(k.Value, "/") {
					t.Errorf("line %d: suspicious key %q (quote the value before it)", k.Line, k.Value)
				}
			}
		}
		for _, c := range n.Content {
			walk(c)
		}
	}
	walk(&root)
}
