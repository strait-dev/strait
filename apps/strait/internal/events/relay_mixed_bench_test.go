//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package events

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

type benchDiscard struct{}

func (benchDiscard) Insert(context.Context, []any) error { return nil }
func (benchDiscard) Healthy(context.Context) bool        { return true }

func (benchDiscard) WriteBarrier(context.Context, string, string, int64) error { return nil }

func (benchDiscard) PublishInvalidations(context.Context, []domain.CacheInvalidation) error {
	return nil
}

// mixedBatch is a batch of every kind of event the relay reads, 25 of each, with
// the database in memory, so the figures are the relay's own work.
func mixedBatch(b *testing.B) (*relayMemory, []store.OutboxEvent) {
	b.Helper()
	t := &testing.T{}
	project := testutil.ID("relay-mixed-bench-project")
	events := make([]store.OutboxEvent, 0, 25*18)
	for range 25 {
		samples := exportSamples(t, project)
		for i := range samples {
			sample := samples[i]
			events = append(events, sample.event)
		}
		events = append(events,
			relayCapturedEvent(t, len(events), project, "cache.job", "jobs", "job-1",
				map[string]any{"id": "job-1", "project_id": project, "version": 3}),
			relayCapturedEvent(t, len(events), project, "cache.api_key", "api_keys", "key-1",
				map[string]any{"key_hash": "hash", "project_id": project, "version": 4}),
			relayStepEvent(t, len(events), project, testutil.ID("relay-mixed-bench-step"), "failed", true),
		)
	}
	memory := newRelayMemory()
	memory.waits = map[string]store.OutboxEventWait{
		"wait-1": {ProjectID: project, EventKey: "k", ExpiresAt: time.Now().Add(time.Hour)},
	}
	return memory, events
}

func BenchmarkMixedPass(b *testing.B) {
	memory, events := mixedBatch(b)
	relay, err := NewRelay(Config{
		Store:     memory,
		Dial:      func(context.Context) (Listener, error) { return nil, nil },
		Analytics: benchDiscard{},
		Barrier:   benchDiscard{},
		Cache:     benchDiscard{},
		BatchSize: len(events) + 1,
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		clear(memory.published)
		clear(memory.exported)
		clear(memory.outcomes)
		memory.webhooks, memory.audits, memory.samples = nil, nil, nil
		memory.appends, memory.batches, memory.detailIDs, memory.resultIDs = nil, nil, nil, nil
		memory.events = events
		b.StartTimer()
		if err := relay.Drain(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMixedExportBatch(b *testing.B) {
	memory, events := mixedBatch(b)
	relay, err := NewRelay(Config{
		Store:     memory,
		Dial:      func(context.Context) (Listener, error) { return nil, nil },
		Analytics: benchDiscard{},
		BatchSize: len(events) + 1,
	})
	if err != nil {
		b.Fatal(err)
	}
	memory.events = events
	for i := range events {
		event := events[i]
		memory.published[event.ID] = true
	}
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		clear(memory.exported)
		memory.detailIDs, memory.resultIDs, memory.stepErrorReads = nil, nil, nil
		b.StartTimer()
		if err := relay.ExportPending(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
