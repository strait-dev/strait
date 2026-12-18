package pipelines

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// PIPE-267: every place a condition can read the status of a step is found, at any depth, in each kind of condition.
func TestPIPE267_OverridesAreRefusedForEveryWayAConditionReadsAStep(t *testing.T) {
	t.Parallel()
	for name, condition := range map[string]string{
		"step_status":    `{"type":"step_status","step_ref":"lint","status":"completed"}`,
		"step_status_in": `{"type":"step_status_in","step_ref":"lint","statuses":["completed"]}`,
		"not":            `{"type":"not","condition":{"type":"step_status","step_ref":"lint","status":"failed"}}`,
		"all_of":         `{"type":"all_of","conditions":[{"type":"eq","left":1,"right":1},{"type":"step_status","step_ref":"lint","status":"completed"}]}`,
		"any_of":         `{"type":"any_of","conditions":[{"type":"eq","left":1,"right":1},{"type":"not","condition":{"type":"step_status","step_ref":"lint","status":"failed"}}]}`,
		"exists":         `{"type":"exists","operand":{"step_ref":"lint"}}`,
		"left":           `{"type":"eq","left":{"step_ref":"lint"},"right":"completed"}`,
		"right":          `{"type":"ne","left":"failed","right":{"step_ref":"lint"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			steps := []domain.PipelineStep{
				{StepRef: "lint"},
				{StepRef: "build"},
				{StepRef: "ship", DependsOn: []string{"lint", "build"}, Condition: json.RawMessage(condition)},
			}
			require.NoError(t, ValidateConditions(steps))
			_, err := ApplyNewRunOverrides(steps, []domain.StepOverride{{StepRef: "lint"}})
			require.ErrorIs(t, err, domain.ErrStepOverrideRefused)
			require.ErrorContains(t, err, `"lint"`)

			kept, err := ApplyNewRunOverrides(steps, []domain.StepOverride{{StepRef: "build"}})
			require.NoError(t, err)
			assert.Len(t, kept, 2)

			kept, err = ApplyStepOverrides(steps, []domain.StepOverride{{StepRef: "lint"}})
			require.NoError(t, err, "a run that exists already is still read")
			assert.Len(t, kept, 2)
		})
	}
}

// PIPE-063: overrides that name no step of the pipeline, or leave none, are the caller's to correct, for a new run.
func TestPIPE063_InvalidOverridesOfANewRunAreRefused(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "lint"}, {StepRef: "build"}}
	for name, overrides := range map[string][]domain.StepOverride{
		"an unknown step turned off":  {{StepRef: "deploy"}},
		"an unknown step turned on":   {{StepRef: "deploy", Enabled: true}},
		"an unknown step among known": {{StepRef: "lint"}, {StepRef: "deploy"}},
		"every step":                  {{StepRef: "lint"}, {StepRef: "build"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := ApplyNewRunOverrides(steps, overrides)
			require.ErrorIs(t, err, domain.ErrStepOverrideRefused)
		})
	}
}
