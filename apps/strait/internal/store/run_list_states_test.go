package store

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// DB-159: a list whose filter names running but not queued would walk the whole backlog of an index
// that holds both as active, so its running runs come from the slots.
func TestRunListFilterReadsRunningRunsFromTheSlots(t *testing.T) {
	t.Parallel()

	const queued, running, waiting, completed = domain.RunStateQueued, domain.RunStateRunning,
		domain.RunStateWaiting, domain.RunStateCompleted
	for name, tc := range map[string]struct {
		filter    RunListFilter
		lists     [][]domain.RunStateName
		fromSlots []bool
	}{
		"DB-159 no state":                   {RunListFilter{}, [][]domain.RunStateName{{}}, []bool{false}},
		"DB-159 running":                    {RunListFilter{Status: new(running)}, [][]domain.RunStateName{{running}}, []bool{true}},
		"DB-159 running, named twice":       {RunListFilter{Statuses: []domain.RunStateName{running, running}}, [][]domain.RunStateName{{running}}, []bool{true}},
		"DB-159 queued":                     {RunListFilter{Status: new(queued)}, [][]domain.RunStateName{{queued}}, []bool{false}},
		"DB-159 queued and running":         {RunListFilter{Statuses: []domain.RunStateName{running, queued}}, [][]domain.RunStateName{{running, queued}}, []bool{false}},
		"DB-159 running and finished":       {RunListFilter{Statuses: []domain.RunStateName{waiting, running, completed}}, [][]domain.RunStateName{{running}, {waiting, completed}}, []bool{true, false}},
		"DB-159 several, none of them live": {RunListFilter{Statuses: []domain.RunStateName{waiting, completed}}, [][]domain.RunStateName{{waiting, completed}}, []bool{false}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			filters := tc.filter.splitRunning()
			require.Len(t, filters, len(tc.lists))
			for i, filter := range filters {
				assert.ElementsMatch(t, tc.lists[i], filter.states())
				var args sqlArgs
				term := filter.stateTerm(&args, "$1")
				if tc.fromSlots[i] {
					assert.Contains(t, term, "run_slots")
					assert.NotContains(t, term, "index_state")
				} else {
					assert.NotContains(t, term, "run_slots")
				}
			}
		})
	}
}
