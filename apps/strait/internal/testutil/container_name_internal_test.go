//go:build integration || crash

package testutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

//nolint:paralleltest,tparallel // t.Setenv cannot run in a parallel test
func TestSharedContainerNames(t *testing.T) {
	t.Run("TOOL-018 two test runs never share a container", func(t *testing.T) {
		assert.NotEqual(t, containerNameFor("postgres", "session-a"), containerNameFor("postgres", "session-b"))
	})

	t.Run("TOOL-018 every package of one run shares one container per kind", func(t *testing.T) {
		first := containerNameFor("postgres", "session-a")
		second := containerNameFor("postgres", "session-a")
		assert.Equal(t, first, second)
		assert.NotEqual(t, first, containerNameFor("redis", "session-a"))
	})

	t.Run("TOOL-018 persisted containers keep one name across runs", func(t *testing.T) {
		t.Setenv("STRAIT_TEST_PERSIST_CONTAINERS", "1")
		assert.Equal(t, containerNameFor("postgres", ""), sharedContainerName("postgres"))
	})
}
