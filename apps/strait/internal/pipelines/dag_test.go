package pipelines

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestValidateDAG_PIPE008(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		steps   []domain.PipelineStep
		wantErr string
	}{
		{
			name:  "valid: single step, no deps",
			steps: []domain.PipelineStep{step("A")},
		},
		{
			name: "valid: linear chain A->B->C",
			steps: []domain.PipelineStep{
				step("A"),
				step("B", "A"),
				step("C", "B"),
			},
		},
		{
			name: "valid: diamond DAG (fan-out + fan-in)",
			steps: []domain.PipelineStep{
				step("A"),
				step("B", "A"),
				step("C", "A"),
				step("D", "B", "C"),
			},
		},
		{
			name: "valid: wide fan-out",
			steps: []domain.PipelineStep{
				step("A"),
				step("B", "A"),
				step("C", "A"),
				step("D", "A"),
				step("E", "A"),
			},
		},
		{
			name: "valid: duplicate dependency refs are deduplicated",
			steps: []domain.PipelineStep{
				step("A"),
				step("B", "A", "A"),
			},
		},
		{
			name: "valid: unordered input falls back to topological validation",
			steps: []domain.PipelineStep{
				step("B", "A"),
				step("A"),
			},
		},
		{
			name: "valid: unordered input with duplicate deps falls back to topological validation",
			steps: []domain.PipelineStep{
				step("B", "A", "A"),
				step("A"),
			},
		},
		{
			name: "valid: complex DAG",
			steps: []domain.PipelineStep{
				step("A"),
				step("B", "A"),
				step("C", "A"),
				step("D", "B"),
				step("E", "B", "C"),
				step("F", "D", "E"),
				step("G", "C"),
			},
		},
		{
			name:    "error: empty steps",
			steps:   nil,
			wantErr: "at least one step",
		},
		{
			name: "error: duplicate step_ref",
			steps: []domain.PipelineStep{
				step("A"),
				step("A"),
			},
			wantErr: "duplicate step_ref",
		},
		{
			name: "error: unknown dependency",
			steps: []domain.PipelineStep{
				step("A"),
				step("B", "missing"),
			},
			wantErr: "unknown step",
		},
		{
			name: "error: self-dependency",
			steps: []domain.PipelineStep{
				step("A", "A"),
			},
			wantErr: "depends on itself",
		},
		{
			name: "error: simple cycle A->B->A",
			steps: []domain.PipelineStep{
				step("A", "B"),
				step("B", "A"),
			},
			wantErr: "cycle detected",
		},
		{
			name: "error: three-node cycle A->B->C->A",
			steps: []domain.PipelineStep{
				step("A", "C"),
				step("B", "A"),
				step("C", "B"),
			},
			wantErr: "cycle detected",
		},
		{
			name: "error: cycle in subgraph",
			steps: []domain.PipelineStep{
				step("A"),
				step("B", "A"),
				step("C", "D"),
				step("D", "C"),
			},
			wantErr: "cycle detected",
		},
		{
			name: "error: all steps depend on each other",
			steps: []domain.PipelineStep{
				step("A", "B", "C"),
				step("B", "A", "C"),
				step("C", "A", "B"),
			},
			wantErr: "cycle detected",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateDAG(tt.steps)
			if tt.wantErr == "" {
				assert.NoError(t, err)

				return
			}

			assertErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestDependencyOrder_ListedAfterDependenciesReturnsPositions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		steps []domain.PipelineStep
		want  []int
	}{
		{
			name:  "empty list",
			steps: nil,
			want:  []int{},
		},
		{
			name: "independent steps keep list order",
			steps: []domain.PipelineStep{
				step("z"),
				step("m"),
				step("a"),
			},
			want: []int{0, 1, 2},
		},
		{
			name: "dependencies listed before dependents",
			steps: []domain.PipelineStep{
				step("root-z"),
				step("root-a"),
				step("join", "root-z", "root-a"),
				step("tail", "join"),
			},
			want: []int{0, 1, 2, 3},
		},
		{
			name: "duplicate dependency ref listed before",
			steps: []domain.PipelineStep{
				step("root"),
				step("child", "root", "root"),
			},
			want: []int{0, 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, DependencyOrder(tt.steps))
		})
	}
}

func TestDependencyOrder_FallbackMatchesFullGraph(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		steps []domain.PipelineStep
	}{
		{
			name: "dependency listed after dependent",
			steps: []domain.PipelineStep{
				step("b", "a"),
				step("a"),
			},
		},
		{
			name: "unknown dependency is ignored",
			steps: []domain.PipelineStep{
				step("a", "missing"),
				step("b", "a"),
			},
		},
		{
			name: "self dependency",
			steps: []domain.PipelineStep{
				step("a"),
				step("b", "b"),
			},
		},
		{
			name: "cycle",
			steps: []domain.PipelineStep{
				step("a", "b"),
				step("b", "a"),
			},
		},
		{
			name: "duplicate step refs",
			steps: []domain.PipelineStep{
				step("a"),
				step("b"),
				step("a", "b"),
				step("b", "a"),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			g := newStepGraph(tt.steps)
			want := g.walk(slices.Clone(g.waits), false)
			assert.Equal(t, want, DependencyOrder(tt.steps))
		})
	}
}

func assertErrorContains(t *testing.T, err error, want string) {
	t.Helper()
	require.Error(t,
		err)
	assert.Contains(t,
		err.
			Error(), want)
}

func step(ref string, deps ...string) domain.PipelineStep {
	return domain.PipelineStep{
		StepRef:   ref,
		DependsOn: deps,
	}
}

func BenchmarkValidateDAG(b *testing.B) {
	steps := benchmarkDAGChain(20)
	for b.Loop() {
		_ = ValidateDAG(steps)
	}
}

func BenchmarkValidateDAG_Chain1000(b *testing.B) {
	steps := benchmarkDAGChain(1000)
	b.ReportAllocs()
	for b.Loop() {
		if err := ValidateDAG(steps); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTopoOrder(b *testing.B) {
	steps := benchmarkDAGChain(100)
	b.ReportAllocs()
	for b.Loop() {
		_ = topoRefs(steps)
	}
}

func BenchmarkTopoOrder_Chain1000(b *testing.B) {
	steps := benchmarkDAGChain(1000)
	b.ReportAllocs()
	for b.Loop() {
		order := topoRefs(steps)
		if len(order) != len(steps) {
			b.Fatalf("order length = %d, want %d", len(order), len(steps))
		}
	}
}

func BenchmarkDependencyOrder_ListedAfterDependencies(b *testing.B) {
	for _, size := range []int{128, 512} {
		b.Run(fmt.Sprintf("roots=%d", size), func(b *testing.B) {
			steps := make([]domain.PipelineStep, 0, size+1)
			deps := make([]string, 0, size)
			for i := range size {
				ref := fmt.Sprintf("root-%04d", i)
				steps = append(steps, domain.PipelineStep{StepRef: ref})
				deps = append(deps, ref)
			}
			steps = append(steps, domain.PipelineStep{StepRef: "join", DependsOn: deps})

			b.ReportAllocs()
			for b.Loop() {
				order := DependencyOrder(steps)
				if len(order) != len(steps) {
					b.Fatalf("order length = %d, want %d", len(order), len(steps))
				}
			}
		})
	}
}

func topoRefs(steps []domain.PipelineStep) []string {
	order := newStepGraph(steps).topoOrder()
	refs := make([]string, len(order))
	for i, stepIdx := range order {
		refs[i] = steps[stepIdx].StepRef
	}
	return refs
}

func benchmarkDAGChain(size int) []domain.PipelineStep {
	steps := make([]domain.PipelineStep, size)
	for i := range steps {
		steps[i] = domain.PipelineStep{StepRef: fmt.Sprintf("step-%04d", i)}
		if i > 0 {
			steps[i].DependsOn = []string{steps[i-1].StepRef}
		}
	}
	return steps
}
