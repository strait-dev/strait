package main

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSecretsAndWritesReachOnlyWhatUsesThem(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-174 only the job that files the issue may write issues", func(t *testing.T) {
		t.Parallel()
		workflow := repoFile(t, ".github/workflows/trivyignore-expiration.yml")
		top, _, found := strings.Cut(workflow, "\njobs:\n")
		require.True(t, found)
		assert.NotContains(t, top, "issues:")
		assert.Contains(t, jobBlocks(t, workflow)["check-expirations"], "issues: write")
	})

	t.Run("TOOL-174 only the step that runs the checks holds the Turbo token", func(t *testing.T) {
		t.Parallel()
		static := jobBlocks(t, repoFile(t, ".github/workflows/static.yml"))["static"]
		before, steps, found := strings.Cut(static, "\n    steps:\n")
		require.True(t, found)
		assert.NotContains(t, before, "TURBO_TOKEN")
		holders := 0
		for step := range strings.SplitSeq(steps, "\n      - ") {
			if strings.Contains(step, "secrets.TURBO_TOKEN") {
				holders++
				assert.Contains(t, step, "name: Run the checks\n")
			}
		}
		assert.Equal(t, 1, holders)
	})
}
