package store

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLeaderWatch(t *testing.T) {
	t.Parallel()
	const lock = int64(42)

	gapOf := func(w *leaderWatch) time.Duration {
		seen, _ := w.sight(lock)
		return time.Since(seen.HeldAt)
	}
	takenBy := func(w *leaderWatch) int64 {
		seen, _ := w.sight(lock)
		return seen.Taken
	}

	t.Run("DUR-056 a lock the process never asks for has no sight", func(t *testing.T) {
		t.Parallel()
		var w leaderWatch
		_, asked := w.sight(lock)
		assert.False(t, asked)
	})
	t.Run("DUR-056 the gap grows from the first ask that gets no answer", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var w leaderWatch
			w.asks(lock)
			time.Sleep(time.Minute)
			w.asks(lock)
			assert.Equal(t, time.Minute, gapOf(&w))
		})
	})
	t.Run("DUR-056 a holder closes the gap, this process or another", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var w leaderWatch
			w.answered(lock, true)
			time.Sleep(time.Minute)
			assert.Zero(t, gapOf(&w), "the process holds the lock")
			w.gaveUp(lock, false)
			time.Sleep(time.Minute)
			assert.Equal(t, time.Minute, gapOf(&w))
			w.answered(lock, false)
			time.Sleep(time.Second)
			assert.Equal(t, time.Second, gapOf(&w), "another process was seen holding it")
			w.gaveUp(lock, false)
			assert.Equal(t, time.Second, gapOf(&w), "a process that does not hold the lock gives up nothing")
		})
	})
	t.Run("DUR-056 a holder change is counted once, not once a pass", func(t *testing.T) {
		t.Parallel()
		var w leaderWatch
		for range 3 {
			w.answered(lock, true)
			w.gaveUp(lock, false)
		}
		assert.EqualValues(t, 1, takenBy(&w), "three passes of one holder")
		w.answered(lock, false)
		assert.EqualValues(t, 1, takenBy(&w))
		w.answered(lock, true)
		assert.EqualValues(t, 2, takenBy(&w), "taken back from another process")
		w.gaveUp(lock, true)
		w.answered(lock, true)
		assert.EqualValues(t, 3, takenBy(&w), "taken again after the session was lost")
	})
}
