package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTheModelsRunWithTheCodeTheyName(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-201 a pull request that changes a model or its checker runs them", func(t *testing.T) {
		t.Parallel()
		pr := pullRequest(t, "feature", false)
		for path, runs := range map[string]bool{
			"apps/strait/specs/runs/Runs.tla":                    true,
			"apps/strait/specs/runs/Runs.cfg":                    true,
			"apps/strait/scripts/check-specs.sh":                 true,
			"apps/strait/internal/testutil/tracelog/tracelog.go": true,
			".github/workflows/specs.yml":                        true,
			"apps/strait/specs/runs/README.md":                   false,
			"apps/strait/internal/api/runs.go":                   false,
			".github/workflows/lint.yml":                         false,
			"apps/strait/internal/testutil/tasks/tasks.go":       false,
		} {
			assert.Equal(t, runs, choose(pr, []string{path}, true, true).Run[specsJob], path)
		}
		assert.True(t, choose(pr, nil, false, false).Run[specsJob], "without a list of changes")
	})

	t.Run("TOOL-201 a full run has them and a push does not", func(t *testing.T) {
		t.Parallel()
		readme := []string{"README.md"}
		assert.True(t, choose(pullRequest(t, "release-please--branches--master", false), readme, true, true).Run[specsJob])
		assert.True(t, choose(pullRequest(t, "feature", false, "ci:full"), readme, true, true).Run[specsJob])
		assert.False(t, choose(event(t, "push", `{}`), nil, false, false).Run[specsJob])
	})

	t.Run("TOOL-201 a draft release starts none, whatever it changes", func(t *testing.T) {
		t.Parallel()
		s := choose(pullRequest(t, "release-please--branches--master", true), nil, true, true)
		s.addModels(true)
		assert.False(t, s.Run[specsJob])
	})

	t.Run("TOOL-201 the plan finds the code that a model names", func(t *testing.T) {
		t.Parallel()
		// specs/step-wait-send names store.ReceiveEventAndCompleteStep.
		plan, _ := planFor(t, "pull_request", prPayload("feature"), "apps/strait/internal/store/event_triggers.go")
		assert.True(t, plan.Run[specsJob])
		plan, _ = planFor(t, "pull_request", prPayload("feature"), "apps/strait/cmd/ciplan/jobs.go")
		assert.False(t, plan.Run[specsJob])
	})

	t.Run("TOOL-201 a name counts in its package or on its type", func(t *testing.T) {
		t.Parallel()
		module := t.TempDir()
		write := func(name, content string) {
			path := filepath.Join(module, filepath.FromSlash(name))
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
			require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		}
		write("specs/runs/README.md", "# Runs\n\n`store.Outside` is not in a table\n\n| Action | Code |\n|---|---|\n"+
			"| `Claim` | `store.ClaimRuns`, `Queries.moveRun()`, `reapStale`, `internal/queue/claim.go` |\n")
		for name, content := range map[string]string{
			"package":   "package store\n\nfunc ClaimRuns() {}\n",
			"method":    "package other\n\ntype Queries[T any] struct{}\n\nfunc (q *Queries[T]) moveRun() {}\n",
			"bare":      "package other\n\nfunc reapStale() {}\n",
			"elsewhere": "package other\n\nfunc ClaimRuns() {}\n\ntype Claim struct{}\n\nfunc moveRun() {}\n",
			"prose":     "package store\n\nfunc Outside() {}\n",
		} {
			write("internal/a/"+name+".go", content)
		}
		names, err := readModelNames(module)
		require.NoError(t, err)
		for file, want := range map[string]bool{
			"apps/strait/internal/a/package.go":      true,
			"apps/strait/internal/a/method.go":       true,
			"apps/strait/internal/a/bare.go":         true,
			"apps/strait/internal/queue/claim.go":    true,
			"apps/strait/internal/a/elsewhere.go":    false,
			"apps/strait/internal/a/prose.go":        false,
			"apps/strait/internal/a/gone.go":         false,
			"apps/strait/internal/a/package_test.go": false,
			"apps/app/a.ts":                          false,
		} {
			got, err := names.changedBy(module, []string{file})
			require.NoError(t, err)
			assert.Equal(t, want, got, file)
		}
	})

	t.Run("TOOL-201 the job runs every model and every check of code against one", func(t *testing.T) {
		t.Parallel()
		job := jobBlocks(t, repoFile(t, ".github/workflows/specs.yml"))[specsJob]
		assert.Contains(t, job, "run: ./scripts/check-specs.sh\n")
		assert.Contains(t, job, "go test -count=1 -tags=integration,longtest -run='^TestConform_'")
	})
}
