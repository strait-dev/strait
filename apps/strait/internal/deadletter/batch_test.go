package deadletter_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/deadletter"
	"strait/internal/domain"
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

func (m *dlqModel) MaskOldestDLQRow(_ context.Context, projectID, jobID string) (string, error) {
	m.writes++
	scope := domain.DLQScope{ProjectID: projectID, JobID: jobID}
	if len(m.visible[scope]) == 0 {
		return "", m.err
	}
	id := m.visible[scope][0]
	m.visible[scope] = m.visible[scope][1:]
	return id, m.err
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
	for i, scope := range runs {
		if admitted[i] {
			m.enter(scope, fmt.Sprintf("new-%03d", i))
		}
	}
	return admitted
}

func TestCapBatch(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-142 a full queue refuses a batch as it refuses one run at a time", func(t *testing.T) {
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
				Policy:        deadletter.Reject,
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
			require.Zero(t, batched.writes, "scenario %d", scenario)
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

	t.Run("RUNS-142 only a capped DropOldest queue trims with the move", func(t *testing.T) {
		t.Parallel()

		limits := deadletter.Limits{MaxPerJob: 3, MaxPerProject: 7}
		want := domain.DLQLimits{MaxPerJob: 3, MaxPerProject: 7}
		assert.Equal(t, want, deadletter.NewCap(newDLQModel(nil), limits, nil).TrimOnEntry())
		limits.Policy = deadletter.Reject
		assert.Zero(t, deadletter.NewCap(newDLQModel(nil), limits, nil).TrimOnEntry())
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
			assert.Zero(t, limit.TrimOnEntry())
		}
		assert.Zero(t, m.reads+m.writes)
	})
}
