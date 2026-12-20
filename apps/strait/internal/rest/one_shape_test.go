package rest

import (
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// notOneThing are the paths whose operations do not answer the same thing.
var notOneThing = map[string]string{
	"/v2/events":                   "sending an event answers what became of it: the runs it started, not the stored event",
	"/v2/sdk/runs/{run_id}/steps":  "the messages are those of protocol/workflow/v1",
	"/v2/sdk/runs/{run_id}/values": "reading a value answers its bytes, storing one its reference",
}

// TestREST588_OneShapeForEachThing holds the list, the create, the read and the change of a thing to one answer type, so
// a caller reads it one way. An answer may say more by embedding that type.
func TestREST588_OneShapeForEachThing(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	shapes := map[string]map[string]reflect.Type{}
	for _, op := range srv.operations().ops {
		thing, does := operationOnThing(op.method, op.path)
		body, ok := op.out.FieldByName("Body")
		if does == "" || !ok || notOneThing[thing] != "" {
			continue
		}
		shape := rowOf(body.Type)
		if does == "list" && shape.Kind() == reflect.Struct {
			if rows, paged := shape.FieldByName("Data"); paged {
				shape = rowOf(rows.Type)
			}
		}
		if shapes[thing] == nil {
			shapes[thing] = map[string]reflect.Type{}
		}
		shapes[thing][does] = shape
	}
	for _, thing := range slices.Sorted(maps.Keys(shapes)) {
		plain := plainest(shapes[thing])
		for does, shape := range shapes[thing] {
			assert.True(t, saysMore(shape, plain), "%s of %s answers %s and another route %s", does, thing, shape, plain)
		}
	}
}

// operationOnThing names the collection of a path and what the operation does with one of its things.
func operationOnThing(method, path string) (thing, does string) {
	path = strings.TrimSuffix(path, "/")
	one := strings.HasSuffix(path, "}")
	if one {
		path = path[:strings.LastIndex(path, "/")]
	}
	switch {
	case !one && method == http.MethodGet:
		return path, "list"
	case !one && method == http.MethodPost:
		return path, "create"
	case one && method == http.MethodGet:
		return path, "read"
	case one && (method == http.MethodPatch || method == http.MethodPut):
		return path, "change"
	}
	return "", ""
}

// plainest is the type that the others may embed.
func plainest(shapes map[string]reflect.Type) reflect.Type {
	var plain reflect.Type
	for _, does := range slices.Sorted(maps.Keys(shapes)) {
		if plain == nil || saysMore(plain, shapes[does]) {
			plain = shapes[does]
		}
	}
	return plain
}

func saysMore(shape, plain reflect.Type) bool {
	if shape == plain {
		return true
	}
	if shape.Kind() != reflect.Struct || plain.Kind() != reflect.Struct {
		return false
	}
	// RunSummary is a Run whose large values no list reads.
	if shape.ConvertibleTo(plain) {
		return true
	}
	for field := range shape.Fields() {
		if field.Anonymous && saysMore(rowOf(field.Type), plain) {
			return true
		}
	}
	return false
}
