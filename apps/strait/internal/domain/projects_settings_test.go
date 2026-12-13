package domain

import (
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
