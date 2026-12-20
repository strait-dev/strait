package rest

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The OpenAPI document names the status that the encoder of each operation writes, because both take it from the
// entry, and the permission that its chain checks.
func TestREST576_DocumentOfEveryOperation(t *testing.T) {
	t.Parallel()
	table := mountedTable(t)
	paths := openAPIPathsOf(t, newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil))
	for _, op := range table.ops {
		item := paths[op.path]
		doc, ok := item[strings.ToLower(op.method)].(map[string]any)
		if !assert.True(t, ok, "%s is not in the document", op.name()) {
			continue
		}
		responses, _ := doc["responses"].(map[string]any)
		var worked []string
		for status := range responses {
			if strings.HasPrefix(status, "2") {
				worked = append(worked, status)
			}
		}
		assert.Equal(t, []string{strconv.Itoa(op.status)}, worked, op.name())
		assert.Contains(t, doc["description"], op.permission.sentence(), op.name())
		assert.NotEmpty(t, doc["x-strait-permission"], op.name())
		switch {
		case op.plane == PlaneInstance:
			assert.Equal(t, "instanceSecretAuth", op.chain[0], op.name())
		case op.permission.guard != nil:
			assert.Contains(t, op.chain, op.permission.String(), op.name())
		}
	}
}
