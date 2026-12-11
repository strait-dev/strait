package scheduler

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leaderLocks is every advisory lock a scheduler loop takes to be the only one
// of its kind, by the name it has in the code. Each one is taken through
// runWithOptionalAdvisoryLock, which runs on RunWithAdvisoryLock when the
// locker is the store, and that is where the lock session is kept alive.
// TestTRIG034_EveryLeaderOnASilentSessionIsReplaced runs every row against a
// session that goes silent.
var leaderLocks = map[string]int64{
	"cronLeaderLockID":                 cronLeaderLockID,
	"chainRelayAdvisoryLockID":         chainRelayAdvisoryLockID,
	"reaperAdvisoryLockID":             reaperAdvisoryLockID,
	"pipelineRepairLockID":             pipelineRepairLockID,
	"reaperHousekeepingLockID":         reaperHousekeepingLockID,
	"anomalyMonitorLockID":             anomalyMonitorLockID,
	"batchAdvisoryLockID":              batchAdvisoryLockID,
	"debounceAdvisoryLockID":           debounceAdvisoryLockID,
	"dependencyReleaseLockID":          dependencyReleaseLockID,
	"dlqAgeOutAdvisoryLockID":          dlqAgeOutAdvisoryLockID,
	"indexMaintainerAdvisoryLockID":    indexMaintainerAdvisoryLockID,
	"partitionEnsurerAdvisoryLockID":   partitionEnsurerAdvisoryLockID,
	"partitionReclaimerAdvisoryLockID": partitionReclaimerAdvisoryLockID,
	"planDriftAdvisoryLockID":          planDriftAdvisoryLockID,
	"promoterAdvisoryLockID":           promoterAdvisoryLockID,
	"sloEvaluatorLockID":               sloEvaluatorLockID,
	"statsAggregatorLockID":            statsAggregatorLockID,
	"retentionRunsLockID":              retentionRunsLockID,
	"retentionKeysLockID":              retentionKeysLockID,
	"retentionEngineLockID":            retentionEngineLockID,
	"retentionPurgeLockID":             retentionPurgeLockID,
	"retentionConnectionsLockID":       retentionConnectionsLockID,
	"retentionBuffersLockID":           retentionBuffersLockID,
	"retentionAlertsLockID":            retentionAlertsLockID,
	"retentionEventsLockID":            retentionEventsLockID,
	"retentionRecordsLockID":           retentionRecordsLockID,
}

// A new loop that takes a leader lock has to be added to leaderLocks, so that
// the netfault table test covers it. The scan reads the LockID of every Job and
// the lock argument of every call that takes one.
func TestTRIG034_EveryLeaderLockIsInTheLivenessTable(t *testing.T) {
	t.Parallel()

	files, err := filepath.Glob("*.go")
	require.NoError(t, err)

	var seen []string
	fset := token.NewFileSet()
	for _, name := range files {
		// advisory_lock.go is the helper every loop calls, not a loop.
		if strings.HasSuffix(name, "_test.go") || name == "advisory_lock.go" {
			continue
		}
		src, err := os.ReadFile(name)
		require.NoError(t, err)
		file, err := parser.ParseFile(fset, name, src, 0)
		require.NoError(t, err)
		ast.Inspect(file, func(n ast.Node) bool {
			var lock ast.Expr
			switch node := n.(type) {
			case *ast.KeyValueExpr:
				if key, ok := node.Key.(*ast.Ident); ok && key.Name == "LockID" {
					lock = node.Value
				}
			case *ast.CallExpr:
				switch fn := node.Fun.(type) {
				case *ast.Ident:
					if fn.Name == "runWithOptionalAdvisoryLock" && len(node.Args) >= 3 {
						lock = node.Args[2]
					}
				case *ast.SelectorExpr:
					if fn.Sel.Name == "RunWithAdvisoryLock" && len(node.Args) >= 3 {
						lock = node.Args[1]
					}
				}
			}
			if lock != nil {
				seen = append(seen, strings.TrimSpace(string(src[fset.Position(lock.Pos()).Offset:fset.Position(lock.End()).Offset])))
			}
			return true
		})
	}

	require.NotEmpty(t, seen)
	for _, expr := range lo.Uniq(seen) {
		// Job.RunOnce takes whichever lock its job names.
		if expr == "j.LockID" {
			continue
		}
		if expr == "job.lockID" {
			// Retention takes one lock per job.
			for _, job := range (&Retention{}).jobs() {
				found := false
				for _, id := range leaderLocks {
					found = found || id == job.lockID
				}
				assert.True(t, found, "retention job %s has a lock that is not in leaderLocks", job.name)
			}
			continue
		}
		_, ok := leaderLocks[expr]
		assert.True(t, ok, "a loop takes the leader lock %q that is not in leaderLocks: add it, so the silent session test covers it", expr)
	}
}

func TestTRIG034_LeaderLocksAreDistinct(t *testing.T) {
	t.Parallel()

	ids := lo.Values(leaderLocks)
	slices.Sort(ids)
	assert.Len(t, lo.Uniq(ids), len(leaderLocks), "two leader loops share a lock, so one would never lead")
}
