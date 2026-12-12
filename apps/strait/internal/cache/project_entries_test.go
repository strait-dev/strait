package cache

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pagedScans answers the looks through Redis from pages, as a large Redis does,
// and ends a clearing after a number of them, as a deadline does.
type pagedScans struct {
	// pages are the matching keys of each page. The cursor is the page.
	pages [][]string
	left  int
	seen  []uint64
}

func (p *pagedScans) DialHook(next redis.DialHook) redis.DialHook { return next }

func (p *pagedScans) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (p *pagedScans) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		scan, ok := cmd.(*redis.ScanCmd)
		if !ok {
			return next(ctx, cmd)
		}
		if p.left == 0 {
			cmd.SetErr(errors.New("out of time"))
			return cmd.Err()
		}
		p.left--
		page, ok := cmd.Args()[1].(uint64)
		if !ok {
			return fmt.Errorf("cursor is a %T", cmd.Args()[1])
		}
		p.seen = append(p.seen, page)
		scan.SetVal(p.pages[page], (page+1)%uint64(len(p.pages)))
		return nil
	}
}

// The relay has little time for a clearing. One that never got through a large
// Redis would be tried for ever, so each try goes on where the last one stopped.
func TestProjectClearingGoesOnWhereItStopped_EVT345(t *testing.T) {
	t.Parallel()
	const entry = "strait:cache:permission:p\x00user"
	setup := func(t *testing.T) (*miniredis.Miniredis, *pagedScans, *ProjectEntries) {
		t.Helper()
		mr := miniredis.RunT(t)
		require.NoError(t, mr.Set(entry, `{"version":7,"value":["jobs:write"]}`))
		scans := &pagedScans{pages: [][]string{nil, nil, nil, nil, {entry}}, left: 2}
		client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		client.AddHook(scans)
		return mr, scans, NewProjectEntries(client, "permission", time.Minute)
	}

	t.Run("three short tries look through all of it once", func(t *testing.T) {
		t.Parallel()
		mr, scans, entries := setup(t)
		require.Error(t, entries.ClearProject(t.Context(), "p"))
		scans.left = 2
		require.Error(t, entries.ClearProject(t.Context(), "p"))
		scans.left = 2
		require.NoError(t, entries.ClearProject(t.Context(), "p"))

		assert.Equal(t, []uint64{0, 1, 2, 3, 4}, scans.seen)
		assert.False(t, mr.Exists(entry))
		assert.Empty(t, entries.stopped)
	})

	t.Run("a try after the barrier ended starts again", func(t *testing.T) {
		t.Parallel()
		_, scans, entries := setup(t)
		entries.barrierTTL = time.Millisecond
		require.Error(t, entries.ClearProject(t.Context(), "p"))
		time.Sleep(2 * time.Millisecond)
		scans.left = 5

		require.NoError(t, entries.ClearProject(t.Context(), "p"))

		assert.Equal(t, []uint64{0, 1, 0, 1, 2, 3, 4}, scans.seen)
	})
}
