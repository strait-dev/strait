package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestReaperAgedDeletes(t *testing.T) {
	t.Parallel()

	const (
		workflowWindow = 48 * time.Hour
		triggerWindow  = 24 * time.Hour
		longWindow     = 720 * time.Hour
		batch          = 7
	)
	type call struct {
		before time.Time
		limit  int
	}
	dbNow := time.Date(2020, 3, 1, 12, 0, 0, 0, time.UTC)
	deletes := []struct {
		name   string
		window time.Duration
		hook   func(*mockReaperStore, func(context.Context, time.Time, int) (int64, error))
		run    func(*Reaper, context.Context)
	}{
		{
			name: "workflow runs", window: workflowWindow,
			hook: func(m *mockReaperStore, fn func(context.Context, time.Time, int) (int64, error)) {
				m.deleteOldWorkflowRunsFn = fn
			},
			run: (*Reaper).reapOldWorkflowRuns,
		},
		{
			name: "event triggers", window: triggerWindow,
			hook: func(m *mockReaperStore, fn func(context.Context, time.Time, int) (int64, error)) {
				m.deleteEventTriggersFinishedBeforeFn = fn
			},
			run: (*Reaper).reapOldEventTriggers,
		},
		{
			name: "outbox history", window: longWindow,
			hook: func(m *mockReaperStore, fn func(context.Context, time.Time, int) (int64, error)) {
				m.deleteOutboxHistoryFn = fn
			},
			run: (*Reaper).reapOutboxHistoryRetention,
		},
		{
			name: "quarantined outbox", window: longWindow,
			hook: func(m *mockReaperStore, fn func(context.Context, time.Time, int) (int64, error)) {
				m.purgeQuarantinedOutboxFn = fn
			},
			run: (*Reaper).purgeStaleQuarantinedOutbox,
		},
	}

	reaper := func(st *mockReaperStore) *Reaper {
		return NewReaper(st, time.Minute, time.Minute, time.Hour, longWindow, true, nil).
			WithWorkflowRetention(workflowWindow).
			WithEventTriggerRetention(triggerWindow).
			WithDeleteBatchSize(batch)
	}

	for _, d := range deletes {
		t.Run("DUR-376 "+d.name+" are deleted a batch at a time from the database clock", func(t *testing.T) {
			t.Parallel()
			var calls []call
			st := &mockReaperStore{dbNow: dbNow}
			d.hook(st, func(_ context.Context, before time.Time, limit int) (int64, error) {
				calls = append(calls, call{before: before, limit: limit})
				return 1, nil
			})

			d.run(reaper(st), context.Background())

			assert.Equal(t, []call{{before: dbNow.Add(-d.window), limit: batch}}, calls)
		})

		t.Run("DUR-376 "+d.name+" are kept when the database clock cannot be read", func(t *testing.T) {
			t.Parallel()
			deleted := 0
			st := &mockReaperStore{dbErr: errors.New("connection refused")}
			d.hook(st, func(context.Context, time.Time, int) (int64, error) {
				deleted++
				return 0, nil
			})

			d.run(reaper(st), context.Background())

			assert.Zero(t, deleted)
		})
	}
}
