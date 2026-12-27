package main

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTheModelsRunOnRequest(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-201 a label, a full run and the release run the models, and a change of one does not", func(t *testing.T) {
		t.Parallel()
		model := []string{"apps/strait/specs/runs/Runs.tla", "apps/strait/scripts/check-specs.sh"}
		assert.False(t, choose(pullRequest(t, "feature", false), model, true, true).Run[specsJob])
		assert.False(t, choose(event(t, "push", `{}`), nil, false, false).Run[specsJob])
		readme := []string{"README.md"}
		assert.True(t, choose(pullRequest(t, "feature", false, "ci:specs"), readme, true, true).Run[specsJob])
		assert.True(t, choose(pullRequest(t, "feature", false, "ci:full"), readme, true, true).Run[specsJob])
		assert.True(t, choose(pullRequest(t, "release-please--branches--master", false), readme, true, true).Run[specsJob])
	})

	t.Run("TOOL-201 the job runs every model and every check of code against one", func(t *testing.T) {
		t.Parallel()
		job := jobBlocks(t, repoFile(t, ".github/workflows/specs.yml"))[specsJob]
		assert.Contains(t, job, fmt.Sprintf("run: ./scripts/check-specs.sh --shard ${{ matrix.shard }}/%d\n", specsShards))
		assert.Contains(t, job, "        if: ${{ matrix.shard == 1 }}\n", "one shard runs the checks of code")
		assert.Contains(t, job, "go test -count=1 -tags=integration -run='^TestConform_'")
	})
}
