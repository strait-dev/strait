package store

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// engineUnscopedReads lists the store reads, by package, that the engine, the
// worker, the scheduler and the gRPC server still call without a scope. A read
// by an id before the project is known, or a background loop across projects,
// is the only reason to be listed. Every other read of these packages goes
// through a scoped method, because a scope turns a row of another project into
// "not found".
var engineUnscopedReads = map[string]string{
	"grpc.GetAPIKeyByHash":                                  "a secret finds the tenant before the caller has a project",
	"grpc.GetOpenWorkerTaskByAssignment":                    "filters on the worker id and the project id the stream authenticated as",
	"grpc.GetOpenWorkerTaskByRunID":                         "filters on the project id the stream authenticated as",
	"grpc.GetRunsByIDs":                                     "recovery: run ids of a lost worker's open tasks, re-enqueued by the disconnect handler and the sweep",
	"grpc.ListRecoverableStaleWorkerTaskRunIDs":             "recovery sweep across every project at stream start",
	"grpc.ListWorkerTasksByWorker":                          "filters on the worker id and the project id the stream authenticated as",
	"scheduler.CountActiveRunsForJob":                       "keyed by a job the caller loaded through its project scope",
	"scheduler.CountProjectActiveRuns":                      "binds the project id as a string",
	"scheduler.CountProjectQueuedRuns":                      "binds the project id as a string",
	"scheduler.CountRunningWorkflowRuns":                    "keyed by a workflow the caller already loaded",
	"scheduler.CountRunsForJobSince":                        "keyed by a job the caller loaded through its project scope",
	"scheduler.GetJob":                                      "platform loop: the reaper and cron paths read the job of a row of any project",
	"scheduler.GetJobHealthStatsForWindows":                 "platform loop: the SLO evaluator reads the windows of every project",
	"scheduler.GetPlanBaseline":                             "reads no tenant row",
	"scheduler.GetRun":                                      "platform loop: the reaper reads the run of an outbox row it holds the id of",
	"scheduler.GetWorkflowRun":                              "platform loop: the reaper and the reminder loop read runs of any project",
	"scheduler.ListAPIKeysDueRotation":                      "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListAllJobSLOs":                              "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListApprovalsPastReminderPoint":              "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListAuditEventsDeadletterWithAttempts":       "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListBatchBufferItems":                        "keyed by the job and batch key of a flushable batch the loop listed",
	"scheduler.ListDLQDepthByJob":                           "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListDueDebouncePending":                      "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListEnabledNotificationChannels":             "binds the project id as a string",
	"scheduler.ListEnabledNotificationChannelsByProjectIDs": "binds the project ids of the rows the loop holds",
	"scheduler.ListExpiredRuns":                             "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListFlushableBatches":                        "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListJobSLOs":                                 "keyed by a job the caller loaded",
	"scheduler.ListOrphanedStepRuns":                        "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListOutboxHistoryPartitions":                 "reads no tenant row",
	"scheduler.ListQueueDepthByJob":                         "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListReceivedEventTriggersWithStaleSteps":     "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListStaleRuns":                               "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListStalledWorkflowRuns":                     "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListWaitingStepRunsWithoutWait":              "platform loop: reads rows of every project and takes no request scope",
	"scheduler.ListWebhookSubscriptions":                    "binds the project id as a string",
	"worker.GetEndpointHealthScore":                         "reads no tenant row",
	"worker.GetRun":                                         "bootstrap: the queue hands the worker a run id and the run names the project",
	"worker.GetWorkflowBySlug":                              "binds the project id of the job as a string",
	"workflow.GetCostGateDefaultAction":                     "timer path: a cost gate deadline fires with a step run id before the run is loaded",
	"workflow.GetOrCreateWorkflowSnapshot":                  "binds the project of the workflow row it is given",
	"workflow.GetRun":                                       "bootstrap: the job run of a step or trigger names its project",
	"workflow.GetRunsByIDs":                                 "timer path: job runs of due triggers, before their project is known",
	"workflow.GetWorkflow":                                  "trigger with no project on the call (internal secret), read by id before the project is known",
	"workflow.GetWorkflowRun":                               "bootstrap: the run row names the project every later read is scoped to",
	"workflow.GetWorkflowStepApprovalByStepRunID":           "timer path: an approval deadline fires with a step run id before the run is loaded",
	"workflow.GetWorkflowStepRun":                           "bootstrap: a step run id from a callback or a timer, before its run is loaded",
	"workflow.ListDependentsByDependencyJob":                "dependency release: the job of a finished run, whose project the run already carries",
	"workflow.ListRunsWithSatisfiedDependencies":            "dependency release: decides the waiting runs it was just given",
	"workflow.ListWaitingRunsByJobIDs":                      "dependency release: run ids of jobs the finished run already scoped",
	"workflow.ListWorkflowStepRunsByIDs":                    "bootstrap: ended step run ids from a job run completion, before their project is known",
}

// engineReadPackages are the packages whose calls the test checks.
var engineReadPackages = []string{"workflow", "worker", "scheduler", "api/grpc"}

func TestEngineUnscopedReadsAreListed(t *testing.T) {
	t.Parallel()

	reads := unscopedStoreReads(t)
	var found []string
	for _, pkg := range engineReadPackages {
		for _, call := range unscopedReadCalls(t, filepath.Join("..", filepath.FromSlash(pkg)), reads) {
			found = append(found, filepath.Base(pkg)+"."+call)
		}
	}
	found = slices.Compact(sortedCopy(found))

	listed := make([]string, 0, len(engineUnscopedReads))
	for name, reason := range engineUnscopedReads {
		assert.NotEmpty(t, reason, "%s needs a reason", name)
		listed = append(listed, name)
	}
	assert.ElementsMatch(t, found, listed,
		"a read the engine, worker, scheduler or gRPC server calls without a scope is listed with a reason, and a read that gains a scope leaves the list")
}

func sortedCopy(in []string) []string {
	out := slices.Clone(in)
	sort.Strings(out)
	return out
}

// unscopedReadCalls parses the non-test files of a package for calls to a
// method named like an unscoped store read.
func unscopedReadCalls(t *testing.T, dir string, reads []string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var calls []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if ok && slices.Contains(reads, sel.Sel.Name) {
				calls = append(calls, sel.Sel.Name)
			}
			return true
		})
	}
	return calls
}
