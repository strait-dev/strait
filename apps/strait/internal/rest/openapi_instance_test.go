package rest

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The document for customers says nothing about the routes of the operator, and the one for the operator has no other.
func TestREST574_InstanceHasItsOwnDocument(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	assert.NotContains(t, string(srv.openAPI.public.json), "/v2/instance")
	var instance struct {
		Paths map[string]any `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(srv.openAPI.instance.json, &instance))
	require.NotEmpty(t, instance.Paths)
	for path := range instance.Paths {
		assert.True(t, strings.HasPrefix(path, "/v2/instance/"), path)
	}
}
