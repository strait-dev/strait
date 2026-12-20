package rest

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
)

// The index of stored permissions must not keep every user that ever signed in.
func TestPermissionKeysOfExpiredEntriesAreDropped_ACC207(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		keys := permissionProjectKeys{entryTTL: time.Minute}
		for i := range 1000 {
			keys.add(fmt.Sprintf("p%d", i), "user")
		}
		keys.add("busy", "gone")
		time.Sleep(time.Minute)
		keys.add("busy", "user")
		assert.Len(t, keys.of("busy"), 2, "an entry that can still be cached is kept")

		time.Sleep(time.Minute)
		keys.add("other", "user")

		assert.Len(t, keys.stored, 2)
		assert.Equal(t, []string{"user"}, keys.of("busy"))
	})
}

// The limit of open streams must not keep a counter for every project.
func TestStreamCountersEndWithTheStreams_REST446(t *testing.T) {
	t.Parallel()
	srv := &Server{config: &config.Config{SSEMaxConns: 10, SSEMaxConnsPerProject: 2}}
	for i := range 1000 {
		project := fmt.Sprintf("p%d", i)
		require.True(t, srv.acquireSSEConn(project))
		require.True(t, srv.acquireSSEConn(project))
		require.False(t, srv.acquireSSEConn(project), "the project's limit holds")
		srv.releaseSSEConn(project)
		require.True(t, srv.acquireSSEConn(project), "a closed stream gives its place back")
		srv.releaseSSEConn(project)
		srv.releaseSSEConn(project)
	}
	assert.Empty(t, srv.sseConns.byProject)
	assert.Zero(t, srv.sseConns.total)
}
