package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBUN034_CheckStepGraph(t *testing.T) {
	t.Parallel()

	step := func(ref string, after ...string) PipelineStep { return PipelineStep{StepRef: ref, DependsOn: after} }
	require.NoError(t, CheckStepGraph(nil))
	require.NoError(t, CheckStepGraph([]PipelineStep{step("d", "b", "c"), step("b", "a"), step("c", "a", "a"), step("a")}))

	for name, tc := range map[string]struct {
		steps  []PipelineStep
		at     int
		field  string
		circle []int
		text   string
	}{
		"BUN-034 no ref":          {[]PipelineStep{step("a"), step("")}, 1, "step_ref", nil, "requires step_ref"},
		"BUN-034 one ref twice":   {[]PipelineStep{step("a"), step("a")}, 1, "step_ref", nil, `duplicate step_ref: "a"`},
		"BUN-034 empty name":      {[]PipelineStep{step("a", "")}, 0, "depends_on", nil, "empty values"},
		"BUN-034 itself":          {[]PipelineStep{step("a", "a")}, 0, "depends_on", nil, "depends on itself"},
		"BUN-034 unknown":         {[]PipelineStep{step("a"), step("b", "gone")}, 1, "depends_on", nil, `unknown step "gone"`},
		"BUN-034 circle of two":   {[]PipelineStep{step("a", "b"), step("b", "a")}, 0, "depends_on", []int{0, 1}, "steps: [a b]"},
		"BUN-034 circle behind a": {[]PipelineStep{step("in", "x"), step("x", "free", "y"), step("y", "x"), step("free")}, 1, "depends_on", []int{1, 2}, "steps: [in x y]"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := CheckStepGraph(tc.steps)
			var graph *StepGraphError
			require.ErrorAs(t, err, &graph)
			assert.Equal(t, tc.at, graph.Step)
			assert.Equal(t, tc.field, graph.Field)
			assert.Equal(t, tc.circle, graph.Circle)
			assert.Equal(t, tc.circle != nil, IsStepCircle(err))
			assert.ErrorContains(t, err, tc.text)
		})
	}
}

func TestBUN043_OrderByDependency(t *testing.T) {
	t.Parallel()

	order := func(graph ...[]int) (placed, circle []int) {
		return OrderByDependency(len(graph), func(i int) []int { return graph[i] })
	}
	placed, circle := order([]int{2}, nil, []int{3}, nil)
	assert.Equal(t, []int{3, 2, 0, 1}, placed, "each after what it needs, and else in its own order")
	assert.Nil(t, circle)

	placed, circle = order([]int{1}, []int{2}, []int{1}, []int{0}, nil)
	assert.Equal(t, []int{4}, placed, "the items of a circle, and those that wait for one, are left out")
	assert.Equal(t, []int{1, 2}, circle)
}

func TestBUN035_CronRefusesTheZoneOfTheServer(t *testing.T) {
	t.Parallel()

	require.NoError(t, CheckCron("@daily", "Europe/Paris"))
	require.NoError(t, CheckCron("@daily", ""))
	require.ErrorIs(t, CheckCron("@daily", "Local"), ErrCronTimezone)
	require.ErrorIs(t, CheckCron("@daily", "Mars/Olympus"), ErrCronTimezone)
}
