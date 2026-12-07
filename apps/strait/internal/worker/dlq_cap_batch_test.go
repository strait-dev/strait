package worker

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dlqModel is a dead-letter queue: the visible runs of each scope, oldest first.
type dlqModel struct {
	visible map[store.DLQScope][]string
	reads   int
	writes  int
	err     error
}

func newDLQModel(start map[store.DLQScope]int) *dlqModel {
	m := &dlqModel{visible: map[store.DLQScope][]string{}}
	for scope, n := range start {
		for i := range n {
			m.enter(scope, fmt.Sprintf("old-%s-%s-%d", scope.ProjectID, scope.JobID, i))
		}
	}
	return m
}

func (m *dlqModel) enter(scope store.DLQScope, runID string) {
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
	return len(m.visible[store.DLQScope{ProjectID: projectID, JobID: jobID}]), m.err
}

func (m *dlqModel) DLQDepthByProject(_ context.Context, projectID string) (int, error) {
	m.reads++
	return m.projectDepth(projectID), m.err
}

func (m *dlqModel) DLQDepths(_ context.Context, scopes []store.DLQScope) (store.DLQCounts, error) {
	m.reads++
	counts := store.DLQCounts{Jobs: map[store.DLQScope]int{}, Projects: map[string]int{}}
	for _, scope := range scopes {
		counts.Jobs[scope] = len(m.visible[scope])
		counts.Projects[scope.ProjectID] = m.projectDepth(scope.ProjectID)
	}
	return counts, m.err
}

func (m *dlqModel) mask(scope store.DLQScope, n int) int {
	n = min(n, len(m.visible[scope]))
	m.visible[scope] = m.visible[scope][n:]
	return n
}

func (m *dlqModel) MaskOldestDLQRow(_ context.Context, projectID, jobID string) (string, error) {
	m.writes++
	scope := store.DLQScope{ProjectID: projectID, JobID: jobID}
	if len(m.visible[scope]) == 0 {
		return "", m.err
	}
	id := m.visible[scope][0]
	m.mask(scope, 1)
	return id, m.err
}

func (m *dlqModel) MaskDLQOverflow(_ context.Context, drop map[store.DLQScope]int) (int64, error) {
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
func oneByOne(t *testing.T, m *dlqModel, cfg DLQCapConfig, runs []store.DLQScope) []bool {
	t.Helper()
	enforcer := NewDLQCapEnforcer(m, cfg, nil)
	admitted := make([]bool, len(runs))
	for i, scope := range runs {
		proceed, err := enforcer.EnforceBeforeTransition(context.Background(), scope.ProjectID, scope.JobID)
		if err != nil {
			require.ErrorIs(t, err, ErrDLQOverflow)
		}
		admitted[i] = proceed
		if proceed {
			m.enter(scope, fmt.Sprintf("new-%03d", i))
		}
	}
	return admitted
}

func asOneBatch(t *testing.T, m *dlqModel, cfg DLQCapConfig, runs []store.DLQScope) []bool {
	t.Helper()
	enforcer := NewDLQCapEnforcer(m, cfg, nil)
	admitted, err := enforcer.AdmitDeadLetters(context.Background(), runs)
	require.NoError(t, err)
	var entered []store.DLQScope
	for i, scope := range runs {
		if admitted[i] {
			m.enter(scope, fmt.Sprintf("new-%03d", i))
			entered = append(entered, scope)
		}
	}
	require.NoError(t, enforcer.TrimDeadLetters(context.Background(), entered))
	return admitted
}

func TestDLQCapEnforcerBatch(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-142 a batch leaves the queue as one run at a time does", func(t *testing.T) {
		t.Parallel()

		scopes := []store.DLQScope{
			{ProjectID: "p1", JobID: "a"},
			{ProjectID: "p1", JobID: "b"},
			{ProjectID: "p2", JobID: "c"},
		}
		random := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // reproducible scenarios, not security.
		for scenario := range 2000 {
			cfg := DLQCapConfig{
				MaxPerJob:     random.IntN(4),
				MaxPerProject: random.IntN(6),
				Policy:        []DLQOverflowPolicy{DLQOverflowDropOldest, DLQOverflowReject}[random.IntN(2)],
			}
			start := map[store.DLQScope]int{}
			for _, scope := range scopes {
				start[scope] = random.IntN(5)
			}
			runs := make([]store.DLQScope, random.IntN(8))
			for i := range runs {
				runs[i] = scopes[random.IntN(len(scopes))]
			}

			sequential, batched := newDLQModel(start), newDLQModel(start)
			wantAdmitted := oneByOne(t, sequential, cfg, runs)
			gotAdmitted := asOneBatch(t, batched, cfg, runs)

			require.Equal(t, wantAdmitted, gotAdmitted, "scenario %d: %+v start %v runs %v", scenario, cfg, start, runs)
			require.Equal(t, sequential.rows(), batched.rows(), "scenario %d: %+v start %v runs %v", scenario, cfg, start, runs)
			require.LessOrEqual(t, batched.reads, 1, "scenario %d", scenario)
			require.LessOrEqual(t, batched.writes, 1, "scenario %d", scenario)
		}
	})

	t.Run("RUNS-142 depths that cannot be read admit every run and report the failure", func(t *testing.T) {
		t.Parallel()

		scope := store.DLQScope{ProjectID: "p", JobID: "j"}
		m := newDLQModel(map[store.DLQScope]int{scope: 5})
		m.err = errors.New("depths unavailable")
		enforcer := NewDLQCapEnforcer(m, DLQCapConfig{MaxPerJob: 1, Policy: DLQOverflowReject}, nil)

		admitted, err := enforcer.AdmitDeadLetters(context.Background(), []store.DLQScope{scope, scope})

		require.ErrorIs(t, err, m.err)
		assert.Equal(t, []bool{true, true}, admitted)
	})

	t.Run("RUNS-142 a trim that cannot be written is reported", func(t *testing.T) {
		t.Parallel()

		scope := store.DLQScope{ProjectID: "p", JobID: "j"}
		m := newDLQModel(map[store.DLQScope]int{scope: 5})
		m.err = errors.New("mask unavailable")
		enforcer := NewDLQCapEnforcer(m, DLQCapConfig{MaxPerJob: 1}, nil)

		require.ErrorIs(t, enforcer.TrimDeadLetters(context.Background(), []store.DLQScope{scope}), m.err)
	})

	t.Run("RUNS-142 no cap and no enforcer read nothing", func(t *testing.T) {
		t.Parallel()

		scopes := []store.DLQScope{{ProjectID: "p", JobID: "j"}}
		m := newDLQModel(nil)
		var none *DLQCapEnforcer
		for _, enforcer := range []*DLQCapEnforcer{none, NewDLQCapEnforcer(m, DLQCapConfig{}, nil)} {
			admitted, err := enforcer.AdmitDeadLetters(context.Background(), scopes)
			require.NoError(t, err)
			assert.Equal(t, []bool{true}, admitted)
			require.NoError(t, enforcer.TrimDeadLetters(context.Background(), scopes))
		}
		assert.Zero(t, m.reads+m.writes)
	})
}
