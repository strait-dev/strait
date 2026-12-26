package events

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/store"
	"strait/internal/testutil"
)

var errExportFault = errors.New("the process is gone")

// faults fails the numbered steps of an export, counted from one.
type faults struct {
	at    []int
	steps int
}

func (f *faults) step() error {
	f.steps++
	if slices.Contains(f.at, f.steps) {
		return errExportFault
	}
	return nil
}

// tokenStore is an analytics store that drops a repeated token, as ClickHouse
// does for each table. An insert can fail on its way there and on its way back.
type tokenStore struct {
	faults *faults
	// refuse are the runs whose rows are turned away, until accept is set.
	refuse []string
	accept bool
	seen   map[string]bool
	landed map[string]int
	// refusals counts the inserts that were refused.
	refusals int
}

func newTokenStore(f *faults, refuse ...string) *tokenStore {
	return &tokenStore{faults: f, refuse: refuse, seen: map[string]bool{}, landed: map[string]int{}}
}

func (s *tokenStore) Insert(_ context.Context, batch clickhouse.Batch, records []any) error {
	if err := s.faults.step(); err != nil {
		return err
	}
	rows := make([]string, 0, len(records))
	for _, record := range records {
		var run, row string
		switch r := record.(type) {
		case clickhouse.RunAnalyticsRecord:
			run, row = r.RunID, "run "+r.RunID
		case clickhouse.RunEventRecord:
			run, row = r.RunID, "event "+r.EventID
		case clickhouse.EventTriggerEventRecord:
			row = "wait " + r.TriggerID
		}
		if !s.accept && run != "" && slices.Contains(s.refuse, run) {
			s.refusals++
			return clickhouse.ErrRefused
		}
		rows = append(rows, row)
	}
	// The day is part of the key: a table looks for a token in one partition.
	token := fmt.Sprintf("%s %s %s", clickhouse.TableOf(records[0]), batch.InsertedAt.Format(time.DateOnly), batch.Token)
	if !s.seen[token] {
		s.seen[token] = true
		for _, row := range rows {
			s.landed[row]++
		}
	}
	return s.faults.step()
}

// The export is stopped at every step it has, before and after each transaction
// and each insert, and once more at every step of what its successor does. Each
// row is in the store once at the end, whatever was stopped.
func TestExportLandsEachRowOnceAfterAFaultAtAnyStep(t *testing.T) {
	t.Parallel()
	project := testutil.ID("export-faults-project")
	runs := []string{testutil.ID("export-faults-a"), testutil.ID("export-faults-b"), testutil.ID("export-faults-c")}

	// export runs passes until everything is marked and returns the steps taken.
	export := func(t *testing.T, refused []string, acceptAfterFault bool, at ...int) int {
		t.Helper()
		ctx := context.Background()
		f := &faults{at: at}
		analytics := newTokenStore(f, refused...)
		memory := newRelayMemory()
		memory.details = map[string]store.OutboxRunDetail{}
		memory.waits = map[string]store.OutboxEventWait{"wait-1": {ProjectID: project, EventKey: "k", RequestedAt: pipelineEventTime}}
		memory.events = append(memory.events, relayWaitEvent(t, 1, project, "wait-1"))
		want := map[string]int{"wait wait-1": 1}
		for i, run := range runs {
			memory.events = append(memory.events, relayRunEvent(t, i+2, project, run, topicRunStateChanged, "completed"))
			memory.details[run] = store.OutboxRunDetail{ProjectID: project, CreatedAt: pipelineEventTime}
			want["run "+run] = 1
			for j := range 3 - i {
				id := testutil.ID(fmt.Sprintf("export-faults-%d-%d", i, j))
				memory.timeline = append(memory.timeline, store.OutboxRunEvent{
					ID: id, RunID: run, Type: "log", CreatedAt: pipelineEventTime.Add(time.Duration(j) * time.Second),
				})
				want["event "+id] = 1
			}
		}
		for _, event := range memory.events {
			memory.published[event.ID] = true
		}
		memory.beforeTx, memory.beforeCommit, memory.afterCommit = f.step, f.step, f.step

		for pass := 0; len(memory.exported) < len(memory.events) || memory.batch.Kind != ""; pass++ {
			require.Less(t, pass, 10, "the export does not end, faults at %v", at)
			// Each pass is a new process: nothing but the two stores outlives the fault.
			relay, _ := newTestRelay(t, memory, func(c *Config) {
				c.Analytics = analytics
				c.TimelinePageSize = 2
			})
			if err := relay.ExportPending(ctx); err != nil {
				require.ErrorIs(t, err, errExportFault)
				analytics.accept = acceptAfterFault
			}
		}

		// A row the store turned away is recorded instead, and so is what it belongs to.
		for _, event := range memory.dead {
			assert.Contains(t, refused, event.AggregateID)
		}
		for row, n := range analytics.landed {
			assert.Equal(t, 1, n, "%s, faults at %v", row, at)
		}
		if len(refused) == 0 || acceptAfterFault && analytics.refusals == 0 {
			testutil.AssertEqual(t, analytics.landed, want)
			assert.Empty(t, memory.dead)
		} else if !acceptAfterFault {
			assert.NotEmpty(t, memory.dead)
			assert.NotContains(t, analytics.landed, "run "+refused[0])
			assert.Equal(t, 1, analytics.landed["run "+runs[1]])
		}
		return f.steps
	}

	for _, tc := range []struct {
		name             string
		refused          []string
		acceptAfterFault bool
	}{
		{"EVT-045 EVT-046 DUR-069 rows the store takes", nil, false},
		{"EVT-045 EVT-060 a run the store refuses", runs[:1], false},
		// Sent whole the batch would land again beside the rows that went apart.
		{"EVT-045 EVT-060 a run the store takes after the fault", runs[:1], true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			steps := export(t, tc.refused, tc.acceptAfterFault)
			require.Greater(t, steps, 20)
			for first := 1; first <= steps; first++ {
				for second := first + 1; second <= first+steps; second++ {
					export(t, tc.refused, tc.acceptAfterFault, first, second)
				}
			}
		})
	}
}

func TestExportBackoff(t *testing.T) {
	t.Parallel()

	t.Run("EVT-224 the wait doubles from the interval to a minute", func(t *testing.T) {
		t.Parallel()
		for failures, want := range []int{2, 2, 4, 8, 16, 32, 60, 60} {
			assert.Equal(t, time.Duration(want)*time.Second, exportDelay(2*time.Second, failures), "%d failures", failures)
		}
		assert.Equal(t, maxExportBackoff, exportDelay(2*time.Second, 1_000_000))
		assert.Equal(t, 5*time.Minute, exportDelay(5*time.Minute, 3), "a longer interval is kept")
	})

	t.Run("EVT-224 failures in a row are counted until a batch is exported", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{
			relayRunEvent(t, 1, testutil.ID("export-backoff"), testutil.ID("export-backoff-run"), topicRunStateChanged, "completed"),
		}
		memory.published[memory.events[0].ID] = true
		analytics := &relayAnalytics{}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Analytics = analytics })
		relay.fence.Store(1)

		assert.Equal(t, 1, relay.exportBacklog(ctx, 0))
		assert.Equal(t, 2, relay.exportBacklog(ctx, 1))
		assert.Empty(t, memory.exported)
		memory.replaced = true
		assert.Zero(t, relay.exportBacklog(ctx, 2), "a replaced relay is not a failing store")
		memory.replaced, analytics.healthy = false, true
		assert.Zero(t, relay.exportBacklog(ctx, 2))
		assert.Len(t, memory.exported, 1)
		assert.Equal(t, 1, memory.batchesOpened, "the same batch is sent until it is in")
	})
}

func TestExportSendsNothingLate(t *testing.T) {
	t.Parallel()

	t.Run("EVT-045 a relay that wakes up after the deadline does not send what it read", func(t *testing.T) {
		t.Parallel()
		analytics := &rowCounter{}
		relay, _ := newTestRelay(t, newRelayMemory(), func(c *Config) { c.Analytics = analytics })
		work := exportWork{batch: store.ExportBatch{ID: "batch", OpenedAt: time.Now()}, readAt: time.Now().Add(-exportTimeout)}

		require.ErrorContains(t, relay.insert(context.Background(), work, "batch", []any{clickhouse.RunEventRecord{}}), "was read")
		assert.Zero(t, analytics.rows)
		work.readAt = time.Now()
		require.NoError(t, relay.insert(context.Background(), work, "batch", []any{clickhouse.RunEventRecord{}}))
		assert.Equal(t, 1, analytics.rows)
	})
}

// During a rolling upgrade the older relay can take over a batch it cannot read.
func TestExportLeavesNewerEventsAlone(t *testing.T) {
	t.Parallel()

	t.Run("EVT-216 an event of a newer version is neither exported nor marked", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		project := testutil.ID("export-version")
		memory := newRelayMemory()
		for i, version := range []int{1, maxEventVersion + 1} {
			event := relayRunEvent(t, i+1, project, testutil.ID(fmt.Sprintf("export-version-%d", i)), topicRunStateChanged, "completed")
			event.Version = version
			memory.events = append(memory.events, event)
			memory.published[event.ID] = true
		}
		analytics := &rowCounter{}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Analytics = analytics })

		require.NoError(t, relay.ExportPending(ctx))
		assert.Equal(t, 1, analytics.rows)
		assert.Equal(t, map[string]bool{memory.events[0].ID: true}, memory.exported)

		_, err := memory.OpenExportBatch(ctx, relayScope, store.ExportBatch{Kind: store.ExportBatchEvents, EventIDs: []string{memory.events[1].ID}})
		require.NoError(t, err)
		require.ErrorContains(t, relay.ExportPending(ctx), "has version")
		assert.Equal(t, 1, analytics.rows)
		assert.Len(t, memory.exported, 1)
		assert.NotEmpty(t, memory.batch.ID, "the batch waits for a relay that can read it")
	})
}
