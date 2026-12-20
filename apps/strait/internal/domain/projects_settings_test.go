package domain

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProjectSettingsRunLineageLimits(t *testing.T) {
	t.Parallel()
	value := func(v int) *int { return &v }

	t.Run("SEC-080 a project that changed nothing has 1000 children and depth 10", func(t *testing.T) {
		t.Parallel()
		settings := DefaultProjectSettings("project")
		assert.Equal(t, 1000, settings.MaxChildRuns)
		assert.Equal(t, 10, settings.MaxLineageDepth)
	})

	t.Run("SEC-080 the caps are accepted up to their upper bound", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, ProjectSettingsPatch{MaxChildRuns: value(1), MaxLineageDepth: value(1)}.Validate())
		require.NoError(t, ProjectSettingsPatch{MaxChildRuns: value(10000), MaxLineageDepth: value(50)}.Validate())
	})

	t.Run("SEC-080 a cap outside its bounds is an invalid setting", func(t *testing.T) {
		t.Parallel()
		for name, patch := range map[string]ProjectSettingsPatch{
			"no children":       {MaxChildRuns: value(0)},
			"too many children": {MaxChildRuns: value(10001)},
			"no depth":          {MaxLineageDepth: value(0)},
			"too deep":          {MaxLineageDepth: value(51)},
		} {
			require.ErrorIs(t, patch.Validate(), ErrInvalidProjectSettings, name)
		}
	})
}

// The bounds are those of decision 11 of v2/p7/plan.md.
func TestProjectSettingsWorkflowLimits(t *testing.T) {
	t.Parallel()
	value := func(v int) *int { return &v }
	settings := DefaultProjectSettings("project")
	assert.Equal(t, []int{1000, 200, 300}, []int{settings.WorkflowMaxSteps, settings.WorkflowMaxBranches, settings.WorkflowCleanupTimeoutSecs})
	for _, inside := range []ProjectSettingsPatch{
		{WorkflowMaxSteps: value(1), WorkflowMaxBranches: value(1), WorkflowCleanupTimeoutSecs: value(60)},
		{WorkflowMaxSteps: value(10000), WorkflowMaxBranches: value(1000), WorkflowCleanupTimeoutSecs: value(3600)},
	} {
		require.NoError(t, inside.Validate())
	}
	for _, outside := range []ProjectSettingsPatch{
		{WorkflowMaxSteps: value(0)},
		{WorkflowMaxSteps: value(10001)},
		{WorkflowMaxBranches: value(0)},
		{WorkflowMaxBranches: value(1001)},
		{WorkflowCleanupTimeoutSecs: value(59)},
		{WorkflowCleanupTimeoutSecs: value(3601)},
	} {
		require.ErrorIs(t, outside.Validate(), ErrInvalidProjectSettings)
	}
}

func TestProjectSettingsHiddenFields(t *testing.T) {
	t.Parallel()
	validate := func(paths ...string) error { return ProjectSettingsPatch{HiddenFields: &paths}.Validate() }

	t.Run("DBG-026 paths of object keys are accepted, and so is none", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validate())
		require.NoError(t, validate("answer", "customer.e-mail address", strings.Repeat("a", 256)))
		many := make([]string, 65)
		for i := range many {
			many[i] = fmt.Sprintf("field%d", i)
		}
		require.NoError(t, validate(many[:64]...))
		require.ErrorIs(t, validate(many...), ErrInvalidProjectSettings)
	})
	t.Run("DBG-026 a path that can match nothing is an invalid setting", func(t *testing.T) {
		t.Parallel()
		for _, path := range []string{"", ".", "a.", ".a", "a..b", "a\x00", "\xff", strings.Repeat("a", 257)} {
			require.ErrorIs(t, validate(path), ErrInvalidProjectSettings, "%q", path)
		}
		require.ErrorIs(t, validate("a", "a"), ErrInvalidProjectSettings)
	})
}
