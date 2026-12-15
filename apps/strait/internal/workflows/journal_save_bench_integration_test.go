//go:build integration

package workflows

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/groupcommit"
	"strait/internal/store"
	"strait/internal/testutil"
)

// countedSaves counts the statements of the Saver's group.
type countedSaves struct {
	SaveStore

	statements atomic.Int64
}

func (c *countedSaves) SaveWorkflowSteps(ctx context.Context, saves []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error) {
	c.statements.Add(1)
	return c.SaveStore.SaveWorkflowSteps(ctx, saves)
}

// BenchmarkSaverParallel saves one step at a time from many calls at once, each of its own run, through the Saver
// and Postgres. It reports the statements of each save (the commits for each save of journal-prototype.md) and the
// p50 and p99 of one save.
func BenchmarkSaverParallel(b *testing.B) {
	for _, mode := range []struct {
		callers int
		think   bool
		gap     time.Duration
	}{{1, false, saveGap}, {64, false, saveGap}, {64, true, 0}, {64, true, saveGap}} {
		b.Run(fmt.Sprintf("callers=%d,think=%t,gap=%s", mode.callers, mode.think, mode.gap), func(b *testing.B) {
			benchmarkSaver(b, mode.callers, mode.think, mode.gap)
		})
	}
}

// benchmarkSaver saves from callers calls at once. With think each call runs code for 20 to 40 ms between two
// saves, about 2,000 saves a second from 64 calls, as busy workflow calls do. gap is the gap of the group.
func benchmarkSaver(b *testing.B, callers int, think bool, gap time.Duration) {
	b.Helper()
	ctx := b.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "workflows-save-bench")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	q := store.New(db.Pool)
	projects := []string{uuid.NewString(), uuid.NewString()}
	for _, project := range projects {
		if err := q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-save-bench", Name: "save-bench"}); err != nil {
			b.Fatal(err)
		}
	}
	runs := make([]Caller, callers)
	for i := range runs {
		run := uuid.Must(uuid.NewV7()).String()
		project := projects[i%len(projects)]
		if _, err := db.Pool.Exec(ctx, `
			WITH r AS (
				INSERT INTO runs (id, project_id, kind, definition_id, state, queued_at, started_at)
				VALUES ($1, $2, 'workflow', $3, 'running', statement_timestamp(), now())
			)
			INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at, lease_duration)
			VALUES ($1, $2, 1, 1, now(), interval '1 hour')`, run, project, uuid.NewString()); err != nil {
			b.Fatal(err)
		}
		runs[i] = Caller{RunID: run, ProjectID: project, Attempt: 1, Claim: 1, MaxSteps: 1 << 30}
	}

	counted := &countedSaves{SaveStore: q}
	s := NewSaver(counted)
	limits := saveLimits
	limits.Gap = gap
	s.group = groupcommit.NewLimited(counted.SaveWorkflowSteps, limits)
	var (
		next    atomic.Int64
		mu      sync.Mutex
		latency = make([]time.Duration, 0, 1<<16)
	)
	save := func(caller Caller, step int) {
		req := &SaveRequest{Steps: []StepWrite{{
			Name: "step", Counter: step, Type: string(domain.StepTypeRun), State: StepCompleted,
			Result: json.RawMessage(`{"ok":true,"n":12345}`),
		}}}
		start := time.Now()
		if _, err := s.Save(ctx, caller, req); err != nil {
			b.Error(err)
			return
		}
		took := time.Since(start)
		mu.Lock()
		latency = append(latency, took)
		mu.Unlock()
	}
	b.ReportAllocs()
	b.ResetTimer()
	if callers == 1 {
		for i := 0; b.Loop(); i++ {
			save(runs[0], i)
		}
	} else {
		b.SetParallelism(callers / 4)
		b.RunParallel(func(pb *testing.PB) {
			n := next.Add(1) - 1
			caller := runs[int(n)%len(runs)]
			random := rand.New(rand.NewPCG(uint64(n), 1))
			for i := 0; pb.Next(); i++ {
				if think {
					time.Sleep(20*time.Millisecond + time.Duration(random.Int64N(int64(20*time.Millisecond))))
				}
				save(caller, i)
			}
		})
	}
	b.StopTimer()
	b.ReportMetric(float64(counted.statements.Load())/float64(b.N), "statements/save")
	slices.Sort(latency)
	if n := len(latency); n > 0 {
		b.ReportMetric(float64(latency[n/2].Microseconds())/1000, "p50-ms")
		b.ReportMetric(float64(latency[n*99/100].Microseconds())/1000, "p99-ms")
	}
}
