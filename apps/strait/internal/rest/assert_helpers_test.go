package rest

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// mustBe returns v as a T and fails the test when it holds something else.
func mustBe[T any](tb testing.TB, v any) T {
	tb.Helper()
	got, ok := v.(T)
	require.True(tb, ok, "got %T", v)
	return got
}

// mustJSONBytes marshals v and fails the test when it cannot.
func mustJSONBytes(tb testing.TB, v any) []byte {
	tb.Helper()
	data, err := json.Marshal(v)
	require.NoError(tb, err)
	return data
}
