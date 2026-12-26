package pipelines

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

type leaseRecordingQueue struct {
	prepared []map[string]int
}

func (q *leaseRecordingQueue) Enqueue(context.Context, *domain.JobRun) error { return nil }

func (q *leaseRecordingQueue) RequeuePausedJobRuns(context.Context, string) (int64, error) {
	return 0, nil
}

func (q *leaseRecordingQueue) PrepareLeasesFor(_ context.Context, ends map[string]int) {
	q.prepared = append(q.prepared, ends)
}

// The rate limit lease of a project is topped up before a step end begins its transaction, so the
// transaction spends tokens from memory and does not lock the bucket row until its commit.
func TestStepCallback_PrepareLeases(t *testing.T) {
	t.Parallel()

	runs := []*domain.JobRun{{ProjectID: "p1"}, {ProjectID: "p2"}, {ProjectID: "p1"}, {}}

	t.Run("each project of the runs is prepared once, with the ends it has", func(t *testing.T) {
		t.Parallel()
		queue := &leaseRecordingQueue{}
		cb := &StepCallback{engine: &PipelineEngine{queue: queue}}

		cb.prepareLeases(context.Background(), runs...)

		assert.Equal(t, []map[string]int{{"p1": 2, "p2": 1}}, queue.prepared)
	})

	t.Run("a step end inside a transaction that is already open prepares nothing", func(t *testing.T) {
		t.Parallel()
		queue := &leaseRecordingQueue{}
		cb := &StepCallback{engine: &PipelineEngine{queue: queue}}
		held := storepkg.ContextWithTx(context.Background(), struct{ pgx.Tx }{})

		cb.prepareLeases(held, runs...)

		assert.Empty(t, queue.prepared, "the open transaction may already hold the bucket row")
	})

	t.Run("a queue that cannot prepare leases is left alone", func(t *testing.T) {
		t.Parallel()
		cb := &StepCallback{engine: &PipelineEngine{queue: &fakeQueueWithoutLeases{}}}

		assert.NotPanics(t, func() { cb.prepareLeases(context.Background(), runs...) })
		assert.NotPanics(t, func() { (&StepCallback{}).prepareLeases(context.Background(), runs...) })
	})
}

type fakeQueueWithoutLeases struct{}

func (*fakeQueueWithoutLeases) Enqueue(context.Context, *domain.JobRun) error { return nil }

func (*fakeQueueWithoutLeases) RequeuePausedJobRuns(context.Context, string) (int64, error) {
	return 0, nil
}
