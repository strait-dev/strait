package store

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runWriters lists every declaration that writes the runs table, directly or through a set move,
// and says why a run it ends has its cost recorded, or why it ends none. The move table
// (TestRUNS146_EveryFinalMoveHasACostDecision) covers the movers that take any state; this list
// is what keeps a statement from ending runs without one of them.
var runWriters = map[string]string{
	// The statements that move runs into any state carry runChargeEffect when the state is final.
	"internal/store/run_moves.go:moveRun":              "charges: runChargeEffect on a final state",
	"internal/store/run_moves.go:buildMoveRunsSQLWith": "charges: its callers add runChargeEffect (buildMoveRunsSQL, the batch)",

	// Set cancels, built by moveRunsSQL, which charges.
	"internal/store/run_deadline.go:cancelDescendantsOf":             "charges: moveRunsSQL",
	"internal/store/run_moves.go:BulkCancelRuns":                     "charges: moveRunsSQL",
	"internal/store/run_moves.go:cancelChildRuns":                    "charges: moveRunsSQL",
	"internal/store/run_moves.go:BulkCancelByFilterScoped":           "charges: moveRunsSQL",
	"internal/store/run_moves.go:cancelActiveRunsForJob":             "charges: moveRunsSQL",
	"internal/store/run_moves.go:cancelJobRunsByPipelineRun":         "charges: moveRunsSQL",
	"internal/store/pipeline_undo.go:CancelIdleJobRunsByPipelineRun": "charges: moveRunsSQL",
	"internal/store/workflow_lifecycle.go:workflowCancelSQL":         "charges: moveRunsSQL",

	// Moves between unfinished states, and writes that leave the state alone.
	"internal/store/run_moves.go:RescheduleRun":                  "ends none: to queued or scheduled",
	"internal/store/run_moves.go:MarkJobRunsPausedByPipelineRun": "ends none: quietMoveRunsSQL",
	"internal/store/run_promotion.go:ActivateScheduledRuns":      "ends none: quietMoveRunsSQL",
	"internal/store/run_promotion.go:WakeSnoozedRuns":            "ends none: quietMoveRunsSQL",
	"internal/store/run_promotion.go:RequeuePausedRuns":          "ends none: quietMoveRunsSQL",
	"internal/store/run_promotion.go:ReleaseDueRetries":          "ends none: clears next_retry_at",
	"internal/store/workers.go:requeueLostWorkerRunsSQL":         "ends none: to queued",
	"internal/queue/pgque_claim.go:pgQueClaimSQL":                "ends none: to running",
	"internal/scheduler/priority_promoter.go:promoteAgedRunsSQL": "ends none: priority",
	"internal/store/retries.go:ScheduleRetry":                    "ends none: next_retry_at",
	"internal/store/retries.go:ClearRetry":                       "ends none: next_retry_at",
	"internal/store/dlq_caps.go:MaskOldDLQRows":                  "ends none: visibility of dead letters",
	"internal/store/dlq_caps.go:MaskOldestDLQRow":                "ends none: visibility of dead letters",
	"internal/store/dlq.go:UnmaskDLQRun":                         "ends none: visibility of dead letters",
	"internal/store/dlq_trim.go:dlqTrimSQL":                      "ends none: visibility of dead letters",
	"internal/store/run_moves.go:UpdateRunMetadata":              "ends none: metadata",
	"internal/store/run_moves.go:UpdateRunMetadataForActiveRun":  "ends none: metadata",
	"internal/store/run_moves.go:UpdateRunDebugMode":             "ends none: debug_mode",
	"internal/store/run_moves.go:ResetRunIdempotencyKey":         "ends none: idempotency_key",
	"internal/store/run_charge.go:RecordUncalledClaim":           "ends none: expires_at",
	"internal/store/bigvalue.go:attachRunPayload":                "ends none: payload_ref of a run just created",

	"internal/store/pipeline_runs.go:updatePipelineRunStatus":         "ends none that is charged: a pipeline run has no calls of its own",
	"internal/store/pipeline_runs.go:CompleteFinishedPipelineRuns":    "ends none that is charged: a pipeline run has no calls of its own",
	"internal/store/pipeline_undo.go:beginPipelineUndo":               "ends none: undo_state",
	"internal/store/pipeline_undo.go:EndPipelineUndo":                 "ends none: undo_state",
	"internal/store/pipeline_undo.go:StartRunsHeldByUndo":             "ends none: started_at and deadline_at",
	"internal/store/workflow_version_check.go:workflowVersionGoneSQL": "ends none: version_id of a workflow run",
	"internal/store/workflow_lifecycle.go:workflowPauseMoveSQL":       "ends none: quietMoveRunsSQL",
	"internal/store/workflow_lifecycle.go:workflowResumeWaitingSQL":   "ends none: quietMoveRunsSQL",
	"internal/store/workflow_lifecycle.go:workflowResumeQueuedSQL":    "ends none: quietMoveRunsSQL",
	"internal/store/workflow_cleanup.go:workflowCleanupDueSQL":        "ends none: scheduled_at of a cleanup run",
}

var writesRuns = regexp.MustCompile(`(?i)\bupdate\s+(public\.)?runs\b`)

func TestRUNS146_EveryRunWriterHasACostDecision(t *testing.T) {
	t.Parallel()
	found := map[string]bool{}
	for _, root := range []string{"../../internal", "../../cmd"} {
		require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return err
			}
			for _, decl := range file.Decls {
				for name, node := range declared(decl) {
					if movesRuns(node) {
						found[strings.TrimPrefix(filepath.ToSlash(path), "../../")+":"+name] = true
					}
				}
			}
			return nil
		}))
	}

	// The builders pass candidates on to each other; the statements are named above.
	for _, builder := range []string{"moveRunsSQL", "quietMoveRunsSQL", "buildMoveRunsSQL"} {
		delete(found, "internal/store/run_moves.go:"+builder)
	}
	assert.ElementsMatch(t, slices.Collect(maps.Keys(runWriters)), slices.Collect(maps.Keys(found)),
		"every declaration that writes runs says how a run it ends is charged (runWriters)")
}

// declared returns the named parts of a top-level declaration.
func declared(decl ast.Decl) map[string]ast.Node {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		return map[string]ast.Node{d.Name.Name: d}
	case *ast.GenDecl:
		out := map[string]ast.Node{}
		for _, spec := range d.Specs {
			if value, ok := spec.(*ast.ValueSpec); ok {
				out[value.Names[0].Name] = value
			}
		}
		return out
	}
	return nil
}

// movesRuns reports whether the node holds a statement that updates runs, or builds a set move.
func movesRuns(node ast.Node) bool {
	var moves bool
	ast.Inspect(node, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.BasicLit:
			if text, err := strconv.Unquote(v.Value); err == nil && v.Kind == token.STRING && writesRuns.MatchString(text) {
				moves = true
			}
		case *ast.CallExpr:
			if fn, ok := v.Fun.(*ast.Ident); ok && (fn.Name == "moveRunsSQL" || fn.Name == "quietMoveRunsSQL" || fn.Name == "buildMoveRunsSQL") {
				moves = true
			}
		}
		return !moves
	})
	return moves
}
