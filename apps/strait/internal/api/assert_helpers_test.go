package api

import (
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
