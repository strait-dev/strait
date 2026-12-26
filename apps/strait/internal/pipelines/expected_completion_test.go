package pipelines

import (
	"fmt"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func expectedFrom(steps []domain.PipelineStep, start time.Time) *time.Time {
	return expectedAfterDone(steps, nil, start)
}

func expectedAfterDone(steps []domain.PipelineStep, done map[string]bool, now time.Time) *time.Time {
	stepRuns := make([]domain.PipelineStepRun, 0, len(steps))
	for i := range steps {
		ref := steps[i].StepRef
		stepRuns = append(stepRuns, domain.PipelineStepRun{StepRef: ref, Status: lo.Ternary(done[ref], domain.StepCompleted, domain.StepWaiting)})
	}
	return ExpectedCompletion(&domain.PipelineRun{Status: domain.WfStatusRunning}, steps, stepRuns, nil, now)
}

// TestExpectedCompletion_PastRuns_PIPE189: what past runs took wins over the
// definition, and a running step only adds the time it has left.
func TestExpectedCompletion_PastRuns_PIPE189(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 100},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 7},
		{StepRef: "disabled by the trigger", ExpectedDurationSecs: 900},
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	typical := map[string]time.Duration{"a": 10 * time.Second}
	started := now.Add(-4 * time.Second)
	run := &domain.PipelineRun{Status: domain.WfStatusRunning}
	stepRuns := []domain.PipelineStepRun{{StepRef: "a", Status: domain.StepRunning, StartedAt: &started}, {StepRef: "b", Status: domain.StepWaiting}}

	got := ExpectedCompletion(run, steps, stepRuns, typical, now)
	require.NotNil(t, got)
	assert.Equal(t, now.Add(13*time.Second), *got)

	run.Status = domain.WfStatusCompleted
	assert.Nil(t, ExpectedCompletion(run, steps, stepRuns, typical, now), "a run that ended expects nothing")
}

func TestExpectedCompletion_LinearDAG_PIPE188(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 10},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
		{StepRef: "c", DependsOn: []string{"b"}, ExpectedDurationSecs: 30},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(60 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_ParallelDAG(t *testing.T) {
	t.Parallel()
	// A -> B (10s), A -> C (20s): critical path is A + C = 5 + 20 = 25s.
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 5},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 10},
		{StepRef: "c", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(25 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_DiamondDAG(t *testing.T) {
	t.Parallel()
	// A(5) -> B(10), A(5) -> C(20) -> D(5). Critical path: A->C->D = 30s.
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 5},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 10},
		{StepRef: "c", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
		{StepRef: "d", DependsOn: []string{"b", "c"}, ExpectedDurationSecs: 5},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(30 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_Recalculation_PIPE189(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 10},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
		{StepRef: "c", DependsOn: []string{"b"}, ExpectedDurationSecs: 30},
	}

	now := time.Date(2026, 1, 1, 0, 0, 15, 0, time.UTC)
	completed := map[string]bool{"a": true}

	got := expectedAfterDone(steps, completed, now)
	require.NotNil(t, got)

	// Remaining: b(20) -> c(30) = 50s from now.
	want := now.Add(50 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_NoExpectedDurations(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a"},
		{StepRef: "b", DependsOn: []string{"a"}},
	}

	start := time.Now()
	got := expectedFrom(steps, start)
	assert.Nil(t, got)
}

func TestExpectedCompletion_MixedDurations(t *testing.T) {
	t.Parallel()
	// Only step a has duration. b has 0.
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 10},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 0},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(10 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_EmptySteps(t *testing.T) {
	t.Parallel()
	got := expectedFrom(nil, time.Now())
	assert.Nil(t, got)
}

func TestExpectedCompletion_SingleStep(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "only", ExpectedDurationSecs: 42},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(42 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_DuplicateDependencyRefs(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 10},
		{StepRef: "b", DependsOn: []string{"a", "a"}, ExpectedDurationSecs: 20},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(30 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_IndependentStepsUseLongestDuration(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "short", ExpectedDurationSecs: 5},
		{StepRef: "long", ExpectedDurationSecs: 30},
		{StepRef: "zero"},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(30 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_UnknownDependencyDoesNotBlockKnownRoots(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "root", ExpectedDurationSecs: 10},
		{StepRef: "child", DependsOn: []string{"root"}, ExpectedDurationSecs: 5},
		{StepRef: "blocked", DependsOn: []string{"missing"}, ExpectedDurationSecs: 30},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(15 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestRecalculateExpectedCompletion_AllCompleted(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 10},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
	}

	completed := map[string]bool{"a": true, "b": true}
	got := expectedAfterDone(steps, completed, time.Now())
	assert.Nil(t, got)
}

func TestRecalculateExpectedCompletion_CompletedParentsUnblockRemainingDAG(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 5},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 10},
		{StepRef: "c", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
	}

	now := time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC)
	completed := map[string]bool{"a": true}
	got := expectedAfterDone(steps, completed, now)
	require.NotNil(t, got)

	want := now.Add(20 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestRecalculateExpectedCompletion_DuplicateRemainingDependencyRefs(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 5},
		{StepRef: "b", DependsOn: []string{"a", "a"}, ExpectedDurationSecs: 10},
		{StepRef: "c", DependsOn: []string{"b", "b"}, ExpectedDurationSecs: 20},
	}

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedAfterDone(steps, nil, now)
	require.NotNil(t, got)

	want := now.Add(35 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestExpectedCompletion_UnorderedDefinitionsUseTopologicalFallback(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 20},
		{StepRef: "a", ExpectedDurationSecs: 10},
		{StepRef: "c", DependsOn: []string{"b"}, ExpectedDurationSecs: 30},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(60 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestRecalculateExpectedCompletion_LargeCompletedPrefix(t *testing.T) {
	t.Parallel()
	steps := expectedCompletionChain(1000)
	completed := make(map[string]bool, 600)
	for i := range 600 {
		completed[steps[i].StepRef] = true
	}

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedAfterDone(steps, completed, now)
	require.NotNil(t, got)

	want := now.Add(400 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func TestRecalculateExpectedCompletion_NonPrefixCompletionUsesFallback(t *testing.T) {
	t.Parallel()
	steps := expectedCompletionChain(5)
	completed := map[string]bool{
		steps[1].StepRef: true,
	}

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedAfterDone(steps, completed, now)
	require.NotNil(t, got)

	want := now.Add(3 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

// Fuzz tests for expected completion.

func FuzzExpectedCompletionCalculation_PIPE190(f *testing.F) {
	f.Add(uint8(3), "a,b,c", ",a,b", 10, 20, 30)
	f.Add(uint8(1), "x", "", 5, 0, 0)
	f.Add(uint8(5), "a,b,c,d,e", ",a,a,b,c", 1, 2, 3)

	f.Fuzz(func(_ *testing.T, numSteps uint8, refsCSV, depsCSV string, d1, d2, d3 int) {
		if numSteps == 0 || numSteps > 20 {
			return
		}

		refs := splitComma(refsCSV)
		deps := splitComma(depsCSV)
		durations := []int{d1, d2, d3}

		if len(refs) < int(numSteps) {
			return
		}

		steps := make([]domain.PipelineStep, numSteps)
		for i := range steps {
			steps[i].StepRef = refs[i]
			if i < len(deps) && deps[i] != "" {
				steps[i].DependsOn = []string{deps[i]}
			}
			if i < len(durations) && durations[i] >= 0 {
				steps[i].ExpectedDurationSecs = durations[i]
			}
		}

		// Must never panic.
		_ = expectedFrom(steps, time.Now())
	})
}

func splitComma(s string) []string {
	if s == "" {
		return nil
	}
	result := []string{}
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == ',' {
			result = append(result, s[start:i])
			start = i + 1
		}
	}
	return result
}

// Adversarial tests.

func TestExpectedCompletion_MaxIntDuration(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 1<<31 - 1},
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := expectedFrom(steps, start)
	require.NotNil(t, got)
	assert.False(t,
		got.Before(start),
	)

	// Should not panic, just produce a far-future time.
}

func TestExpectedCompletion_ZeroDuration(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "a", ExpectedDurationSecs: 0},
		{StepRef: "b", DependsOn: []string{"a"}, ExpectedDurationSecs: 0},
	}

	// All zero durations, has steps with ExpectedDurationSecs but all are 0.
	// hasAny check looks for > 0, so this should return nil.
	got := expectedFrom(steps, time.Now())
	assert.Nil(t, got)
}

func TestExpectedCompletion_1000StepPipeline(t *testing.T) {
	t.Parallel()
	steps := expectedCompletionChain(1000)

	start := time.Now()
	got := expectedFrom(steps, start)
	require.NotNil(t, got)

	want := start.Add(1000 * time.Second)
	assert.True(t,
		got.Equal(
			want))
}

func BenchmarkCalculateExpectedCompletion(b *testing.B) {
	steps := expectedCompletionChain(100)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	b.ReportAllocs()
	for b.Loop() {
		_ = expectedFrom(steps, start)
	}
}

func BenchmarkCalculateExpectedCompletion_Chain1000(b *testing.B) {
	steps := expectedCompletionChain(1000)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	b.ReportAllocs()
	for b.Loop() {
		got := expectedFrom(steps, start)
		if got == nil {
			b.Fatal("expected non-nil result")
		}
	}
}

func BenchmarkRecalculateExpectedCompletion_PartialChain100(b *testing.B) {
	steps := expectedCompletionChain(100)
	completed := make(map[string]bool, 50)
	for i := range 50 {
		completed[steps[i].StepRef] = true
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	b.ReportAllocs()
	for b.Loop() {
		_ = expectedAfterDone(steps, completed, now)
	}
}

func BenchmarkRecalculateExpectedCompletion_PartialChain1000(b *testing.B) {
	steps := expectedCompletionChain(1000)
	completed := make(map[string]bool, 500)
	for i := range 500 {
		completed[steps[i].StepRef] = true
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	b.ReportAllocs()
	for b.Loop() {
		got := expectedAfterDone(steps, completed, now)
		if got == nil {
			b.Fatal("expected non-nil result")
		}
	}
}

func expectedCompletionChain(size int) []domain.PipelineStep {
	steps := make([]domain.PipelineStep, size)
	for i := range steps {
		steps[i] = domain.PipelineStep{
			StepRef:              fmt.Sprintf("step-%04d", i),
			ExpectedDurationSecs: 1,
		}
		if i > 0 {
			steps[i].DependsOn = []string{steps[i-1].StepRef}
		}
	}
	return steps
}
