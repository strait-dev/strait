package workers

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// panickingTasks panics at its first look and answers the rest.
type panickingTasks struct{ looks int }

func (p *panickingTasks) ListAwaitedTasks(_ context.Context, _ store.SystemScope, ids []string, _ bool) ([]store.AwaitedTask, error) {
	p.looks++
	if p.looks == 1 {
		panic("bug")
	}
	return []store.AwaitedTask{{ID: ids[0], Result: &domain.WorkerTaskResult{}}}, nil
}

// Every call of an engine waits for this one loop, so a defect in one look must not end it.
func TestTaskWaiterSurvivesAPanic(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stored := &panickingTasks{}
		w := newTaskWaiter(stored, nil)
		seen, stop := w.watch("task")
		defer stop()
		wg := tasks.New(t)
		wg.Go(func() { w.run(ctx) })

		assert.Equal(t, "task", (<-seen).ID)
		assert.Equal(t, 2, stored.looks)
		cancel()
		wg.Wait()
	})
}
