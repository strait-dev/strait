package deadletter_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"strait/internal/deadletter"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dlqModel is a dead-letter queue: the visible runs of each scope, oldest first.
type dlqModel struct {
	visible map[domain.DLQScope][]string
	reads   int
	writes  int
	err     error
}

func newDLQModel(start map[domain.DLQScope]int) *dlqModel {
	m := &dlqModel{visible: map[domain.DLQScope][]string{}}
	for scope, n := range start {
		for i := range n {
			m.enter(scope, fmt.Sprintf("old-%s-%s-%d", scope.ProjectID, scope.JobID, i))
		}
	}
	return m
}

func (m *dlqModel) enter(scope domain.DLQScope, runID string) {
	m.visible[scope] = append(m.visible[scope], runID)
}

func (m *dlqModel) projectDepth(projectID string) int {
	depth := 0
	for scope, runs := range m.visible {
		if scope.ProjectID == projectID {
			depth += len(runs)
		}
	}
	return depth
}

func (m *dlqModel) DLQDepth(_ context.Context, projectID, jobID string) (int, error) {
	m.reads++
	return len(m.visible[domain.DLQScope{ProjectID: projectID, JobID: jobID}]), m.err
}

func (m *dlqModel) DLQDepthByProject(_ context.Context, projectID string) (int, error) {
	m.reads++
	return m.projectDepth(projectID), m.err
}

func (m *dlqModel) DLQDepths(_ context.Context, scopes []domain.DLQScope) (domain.DLQCounts, error) {
	m.reads++
	counts := domain.DLQCounts{Jobs: map[domain.DLQScope]int{}, Projects: map[string]int{}}
	for _, scope := range scopes {
		counts.Jobs[scope] = len(m.visible[scope])
		counts.Projects[scope.ProjectID] = m.projectDepth(scope.ProjectID)
	}
	return counts, m.err
}

func (m *dlqModel) mask(scope domain.DLQScope, n int) int {
	n = min(n, len(m.visible[scope]))
	m.visible[scope] = m.visible[scope][n:]
	return n
}

func (m *dlqModel) MaskOldestDLQRow(_ context.Context, projectID, jobID string) (string, error) {
	m.writes++
	scope := domain.DLQScope{ProjectID: projectID, JobID: jobID}
	if len(m.visible[scope]) == 0 {
		return "", m.err
	}
	id := m.visible[scope][0]
	m.mask(scope, 1)
	return id, m.err
}

func (m *dlqModel) MaskDLQOverflow(_ context.Context, drop map[domain.DLQScope]int) (int64, error) {
	m.writes++
	var masked int
	for scope, n := range drop {
		masked += m.mask(scope, n)
	}
	return int64(masked), m.err
}

func (m *dlqModel) rows() []string {
	var rows []string
	for _, runs := range m.visible {
		rows = append(rows, runs...)
	}
	slices.Sort(rows)
	return rows
}

// oneByOne dead-letters the runs the way a single failure does.
func oneByOne(t *testing.T, m *dlqModel, limits deadletter.Limits, runs []domain.DLQScope) []bool {
	t.Helper()
	limit := deadletter.NewCap(m, limits, nil)
	admitted := make([]bool, len(runs))
	for i, scope := range runs {
		runID := fmt.Sprintf("new-%03d", i)
		state, _ := limit.Target(context.Background(),
			deadletter.Run{ProjectID: scope.ProjectID, JobID: scope.JobID, RunID: runID}, "boom")
		admitted[i] = state == domain.RunStateDeadLetter
		if admitted[i] {
			m.enter(scope, runID)
		}
	}
	return admitted
}

func asOneBatch(t *testing.T, m *dlqModel, limits deadletter.Limits, runs []domain.DLQScope) []bool {
	t.Helper()
	limit := deadletter.NewCap(m, limits, nil)
	admitted, err := limit.AdmitDeadLetters(context.Background(), runs)
	require.NoError(t, err)
	var entered []domain.DLQScope
	for i, scope := range runs {
		if admitted[i] {
			m.enter(scope, fmt.Sprintf("new-%03d", i))
			entered = append(entered, scope)
		}
	}
	require.NoError(t, limit.TrimDeadLetters(context.Background(), entered))
	return admitted
}

func TestCapBatch(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-142 a batch leaves the queue as one run at a time does", func(t *testing.T) {
		t.Parallel()

		scopes := []domain.DLQScope{
			{ProjectID: "p1", JobID: "a"},
			{ProjectID: "p1", JobID: "b"},
			{ProjectID: "p2", JobID: "c"},
		}
		random := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // reproducible scenarios, not security.
		for scenario := range 2000 {
			limits := deadletter.Limits{
				MaxPerJob:     random.IntN(4),
				MaxPerProject: random.IntN(6),
				Policy:        []deadletter.Policy{deadletter.DropOldest, deadletter.Reject}[random.IntN(2)],
			}
			start := map[domain.DLQScope]int{}
			for _, scope := range scopes {
				start[scope] = random.IntN(5)
			}
			runs := make([]domain.DLQScope, random.IntN(8))
			for i := range runs {
				runs[i] = scopes[random.IntN(len(scopes))]
			}

			sequential, batched := newDLQModel(start), newDLQModel(start)
			wantAdmitted := oneByOne(t, sequential, limits, runs)
			gotAdmitted := asOneBatch(t, batched, limits, runs)

			require.Equal(t, wantAdmitted, gotAdmitted, "scenario %d: %+v start %v runs %v", scenario, limits, start, runs)
			require.Equal(t, sequential.rows(), batched.rows(), "scenario %d: %+v start %v runs %v", scenario, limits, start, runs)
			require.LessOrEqual(t, batched.reads, 1, "scenario %d", scenario)
			require.LessOrEqual(t, batched.writes, 1, "scenario %d", scenario)
		}
	})

	t.Run("RUNS-142 depths that cannot be read admit every run and report the failure", func(t *testing.T) {
		t.Parallel()

		scope := domain.DLQScope{ProjectID: "p", JobID: "j"}
		m := newDLQModel(map[domain.DLQScope]int{scope: 5})
		m.err = errors.New("depths unavailable")
		limit := deadletter.NewCap(m, deadletter.Limits{MaxPerJob: 1, Policy: deadletter.Reject}, nil)

		admitted, err := limit.AdmitDeadLetters(context.Background(), []domain.DLQScope{scope, scope})

		require.ErrorIs(t, err, m.err)
		assert.Equal(t, []bool{true, true}, admitted)
	})

	t.Run("RUNS-142 a trim that cannot be written is reported", func(t *testing.T) {
		t.Parallel()

		scope := domain.DLQScope{ProjectID: "p", JobID: "j"}
		m := newDLQModel(map[domain.DLQScope]int{scope: 5})
		m.err = errors.New("mask unavailable")
		limit := deadletter.NewCap(m, deadletter.Limits{MaxPerJob: 1}, nil)

		require.ErrorIs(t, limit.TrimDeadLetters(context.Background(), []domain.DLQScope{scope}), m.err)
	})

	t.Run("RUNS-142 no cap and a nil cap read nothing", func(t *testing.T) {
		t.Parallel()

		scopes := []domain.DLQScope{{ProjectID: "p", JobID: "j"}}
		m := newDLQModel(nil)
		var none *deadletter.Cap
		for _, limit := range []*deadletter.Cap{none, deadletter.NewCap(m, deadletter.Limits{}, nil)} {
			admitted, err := limit.AdmitDeadLetters(context.Background(), scopes)
			require.NoError(t, err)
			assert.Equal(t, []bool{true}, admitted)
			require.NoError(t, limit.TrimDeadLetters(context.Background(), scopes))
		}
		assert.Zero(t, m.reads+m.writes)
	})
}
