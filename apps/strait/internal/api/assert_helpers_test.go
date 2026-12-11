package api

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// mustBe returns v as a T and fails the test when it holds something else.
func mustBe[T any](t testing.TB, v any) T {
	t.Helper()
	got, ok := v.(T)
	require.True(t, ok, "got %T", v)
	return got
}

// mustJSONBytes marshals v and fails the test when it cannot.
func mustJSONBytes(t testing.TB, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	require.NoError(t, err)
	return data
}
