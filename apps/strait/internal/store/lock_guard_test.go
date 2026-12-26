package store

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A session-level advisory lock lasts as long as its session, so a lock taken
// anywhere else would keep the old holder's place for as long as the operating
// system keeps a dead connection, which is hours. Leader locks are taken in
// lock_session.go (RunWithAdvisoryLock) and, for the outbox relay, in its own
// listener session, both of which ping the session and give it a lease.
func TestTRIG034_SessionAdvisoryLocksAreTakenOnlyWhereTheSessionIsKeptAlive(t *testing.T) {
	t.Parallel()

	allowed := map[string]string{
		"internal/store/lock_session.go":          "RunWithAdvisoryLock takes its lock with a lease and pings",
		"internal/store/event_outbox_listener.go": "the relay session takes its lock with a lease and pings",
		"internal/store/timers.go":                "the timer leader session takes its lock with a lease and pings",
		"internal/store/store.go":                 "TryAdvisoryLock and ReleaseAdvisoryLock, for stores without a pinned session",
		"internal/crash/outbox_relay.go":          "a crash test tool that holds locks on purpose",
		"internal/loadtest/chaos.go":              "a load test that probes whether the reaper lock is held",
		"internal/testutil/testdb.go":             "test database setup, held for a moment",
		"internal/testutil/stack/approle.go":      "real-binary test stacks prepare the shared app role one at a time",
	}
	root := filepath.Join("..", "..")
	var offenders []string
	err := filepath.WalkDir(filepath.Join(root, "internal"), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(src)
		if !strings.Contains(text, "pg_try_advisory_lock(") && !strings.Contains(text, "pg_advisory_lock(") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if _, ok := allowed[filepath.ToSlash(rel)]; !ok {
			offenders = append(offenders, filepath.ToSlash(rel))
		}
		return nil
	})
	require.NoError(t, err)
	assert.Empty(t, offenders, "these files take a session advisory lock outside RunWithAdvisoryLock and the relay listener: "+
		"use RunWithAdvisoryLock, or give the session a lease and a ping")
}
