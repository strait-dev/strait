package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
)

// guard names tests of one package, the module directory of which is dir, that
// read files of other packages: mostly source they hold to a rule, such as who
// may open a platform scope. No import leads from those files to the package,
// so the go-changed job does not run the tests when the files change, and a
// push runs no unit test at all. No test names means the whole package.
type guard struct {
	dir   string
	tests []string
}

// sourceGuards run in the guards check of the static job, on every change to a
// Go input. guards_test.go finds every test that reads outside its package and
// fails while one is not here.
var sourceGuards = []guard{
	{dir: "cmd/ciplan"},
	{dir: "cmd/protocompat", tests: []string{"TestCommittedPagesAreCurrent", "TestRunWritesWhatIsStale", "TestSDK155AnSDKRowNeedsAPassingResult"}},
	{dir: "cmd/strait", tests: []string{
		"TestComposeRuntimeContract", "TestComposeGRPCDefaultsRefusePublicPlaintext", "TestDevComposeRunsTheServerAsTheAppRole_CFG070",
		"TestWRK220_SelfhostSplitProfile", "TestMigrateCreateNumbersAfterTheEmbeddedHistory",
	}},
	{dir: "internal/rest", tests: []string{
		"TestAuditSchemaGeneratedIsFresh", "TestDocsRequestExamplesMatchRuntimeOpenAPI_REST147",
		"TestEveryAuditActionConstHasCallSite_REC011", "TestSecurityCIGates", "TestSecurityFindingRegistry",
		"TestSecurityPentestMapping", "TestWorkflowProtocol_WFL231_TheOpenAPIDocumentNamesTheFieldsOfTheSchemas",
		"TestWorkflowProtocol_WFL231_TheWorkerProtoCarriesTheFieldsOfTheCall",
	}},
	{dir: "internal/worker", tests: []string{"TestDUR095_DueTimesDoNotComeFromTheProcessClock", "TestHTTPDispatchMovesTheMetricOfItsAlert"}},
	{dir: "internal/workers", tests: []string{
		"TestGeneratedProtocolCodeIsCurrent_PROTO043",
		"TestProtocolMessages",
		"TestSharedShapes_PROTO044_TheProtocolsHaveTheFieldsOfRest",
		"TestSharedShapes_PROTO044_TheProtocolsHaveTheValuesOfRest",
		"TestSignedCall_TheVectorsOfTheSpec",
		"TestSpecExamples_PROTO044_EachParsesAndEveryMessageHasOne",
		"TestSpecExamples_PROTO044_StepsFitTheWorkflowProtocol",
		"TestStateTable_PROTO045_TheSpecShowsTheTableOfTheGateway",
	}},
	{dir: "internal/workflows", tests: []string{
		"TestNewCallRequest_SignedEnvelope_PROTO039_WFL163", "TestProtocolMessages_WFL231_WhatTheServerSendsFitsTheSchemas", "TestInvoke_WFL091_TheErrorOfAChildFitsTheProtocol",
	}},
	{dir: "internal/workflowclient"},
	{dir: "internal/workers/protocol", tests: []string{"TestProtocolBreakingChanges", "TestProtocolFixtures", "TestSDK163_EverySharedErrorCodeHasAPage", "TestSDK163_TheSharedNamesStandAlone"}},
	{dir: "internal/config", tests: []string{
		"TestCFG042OnlyConfigReadsTheEnvironment", "TestCFG043EnvDocsListEveryVariable", "TestCFG121_ZeroLoadsWhereTheDocsGiveItAMeaning", "TestCFG123_EverySettingIsRead",
		"TestEnvExample_ListsAllAuditVars",
	}},
	{dir: "internal/crashpoint", tests: []string{"TestEveryPointHasOneCallSite"}},
	{dir: "internal/crypto", tests: []string{
		"TestOneCanonicalKeyHash", "TestSigningGoldenVectors", "TestSigningRejectedVectors",
		"TestSigningRunVectors", "TestTokenHashKinds",
	}},
	{dir: "internal/domain", tests: []string{
		"TestDOM086_ErrorTagsAreUnique", "TestSpecsFailureReasonMatchesDomain", "TestSpecsRunFSMMatchesDomain",
		"TestSpecsUseOneRunFSM", "TestSpecsPipelineFSMsMatchDomain", "TestSpecsWaitApprovalFSMsMatchCode",
		"TestStepKey", "TestStepTypesAreTheOnesOfTheProtocol",
	}},
	{dir: "internal/events", tests: []string{"TestStrongCachePoliciesHaveOutboxInvalidation"}},
	{dir: "internal/gostmtlint", tests: []string{"TestServerCodeHasNoGoStatement", "TestRepositoryHasNoRetiredImport"}},
	{dir: "internal/logdrain", tests: []string{"TestAuditSIEMDrain_PayloadMatchesSchema"}},
	{dir: "internal/migrationlint", tests: []string{
		"TestLintPairs_AllRepoMigrationsArePaired_TOOL013", "TestLint_NewMigrationsPassClean_TOOL012_TOOL024",
		"TestRunReportAndExitCode", "TestTOOL294_ShippedFindings", "TestV2RulesStartAfterTheBaseline",
	}},
	{dir: "internal/queue", tests: []string{
		"TestReaderDiscipline_ASTWalkHasNoPanic", "TestReaderDiscipline_RunSelectsFilterVisibility",
	}},
	{dir: "internal/runstatelint", tests: []string{
		"TestRepositoryFindsRunsByIndexState", "TestRepositoryStatementsSayTheirRunKinds",
	}},
	{dir: "internal/scheduler", tests: []string{"TestTRIG034_EveryLeaderLockIsInTheLivenessTable"}},
	{dir: "internal/skiplocklint", tests: []string{"TestRepositoryUsesOnlyTheAllowList"}},
	{dir: "internal/store", tests: []string{
		"TestDB087EveryPoolGoesThroughNewPoolConfig", "TestEngineUnscopedReadsAreListed",
		"TestPlatformAccessIsListed", "TestRUNS146_EveryRunWriterHasACostDecision",
		"TestRequestCodeCannotReachSystemAccess",
		"TestTRIG034_SessionAdvisoryLocksAreTakenOnlyWhereTheSessionIsKeptAlive",
		"TestUsageDailyShardMatchesTheConstraint",
	}},
	{dir: "internal/telemetry", tests: []string{
		"TestAlertRules", "TestAuditAlerts_PromQLParses", "TestAuditAlerts_RequiredAlertsPresent", "TestAuditDashboardDrift",
		"TestAuditDashboard_JSONValid_OBS045", "TestExportedMetricNames",
		"TestOBS015_EverySpanAttributeIsInTheTable", "TestOBS015_EverySpanNameIsInTheTable",
		"TestGrafanaDashboards_DatasourceAndIntervalVariables", "TestGrafanaDashboards_JSONValidAndRegisteredMetrics",
		"TestGrafanaDashboards_MetricRefsRegistered", "TestGrafanaDashboards_PromQLShape",
		"TestGrafanaProvisioningFiles", "TestGrafanaSmokeScriptSyntax", "TestMetricIDLabels",
		"TestMetricsPolicy_HistogramSuffixes", "TestMetricsPolicy_NamingConvention_OBS021",
		"TestPrometheusRules_MetricsExist_OBS044", "TestPrometheusRules_PoolSheddingComparesRefusalsWithRequests_OBS108",
		"TestPackagesMonitoringMetricsAreRegistered", "TestPrometheusRules_Promtool", "TestPrometheusRules_RecordingRulesPresent",
		"TestPrometheusRules_Shape", "TestQueueDepthQueries", "TestSecuritySpanAttributes",
	}},
	{dir: "internal/webhook", tests: []string{"TestSecurityConstantTimeCompare", "TestSecurityOutboundSignature"}},
}

// repositoryGuards read every tracked file, Markdown and workflows included,
// so the repository check of the static job runs them on every run, whatever
// changed.
var repositoryGuards = []guard{
	{dir: "internal/docscheck", tests: []string{"TestNoFileHasADash"}},
	{dir: "internal/events", tests: []string{"TestNoChangeDataCaptureReferenceRemains"}},
}

// staticPackages are the packages other checks of the static job test whole on
// every change to a Go input: lint-rules and readmes. Their tests need no guard.
var staticPackages = []string{"internal/depguardcheck", "internal/docscheck", "internal/httputil"}

// goTests is the go test runs of a set of guards: one for the whole packages
// and one for the named tests, each with the packages it covers.
func goTests(guards []guard) [][]string {
	var whole, named, names []string
	for _, g := range guards {
		pkg := "./" + g.dir
		if len(g.tests) == 0 {
			whole = append(whole, pkg)
			continue
		}
		named = append(named, pkg)
		names = append(names, g.tests...)
	}
	slices.Sort(names)
	base := []string{"test", "-count=1", "-timeout=10m"}
	var runs [][]string
	if len(whole) > 0 {
		runs = append(runs, slices.Concat(base, whole))
	}
	if len(named) > 0 {
		// One pattern for every package: a name another listed package also has
		// runs there too, which costs a test and misses none.
		run := "^(" + strings.Join(slices.Compact(names), "|") + ")$"
		runs = append(runs, slices.Concat(base, []string{"-run", run}, named))
	}
	return runs
}

func guardsCommand(ctx context.Context, flags *flag.FlagSet, args []string, stdout io.Writer) error {
	dir := flags.String("dir", ".", "Go module directory")
	repository := flags.Bool("repository", false, "run the scans of the whole repository instead")
	if err := flags.Parse(args); err != nil {
		return err
	}
	guards := sourceGuards
	if *repository {
		guards = repositoryGuards
	}
	var failed error
	for _, args := range goTests(guards) {
		fmt.Fprintln(stdout, "go", strings.Join(args, " "))
		cmd := exec.CommandContext(ctx, "go", args...)
		cmd.Dir = *dir
		cmd.Stdout, cmd.Stderr = stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			failed = errors.Join(failed, fmt.Errorf("go test: %w", err))
		}
	}
	return failed
}
