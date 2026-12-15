package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/insights"
	"strait/internal/store"
	"strait/internal/usage"
)

// root.go

func TestNewRootCommand_Structure(t *testing.T) {
	t.Parallel()

	cmd := newRootCommand()
	require.Equal(
		t, "strait",
		cmd.Use)
	require.True(t,
		cmd.
			SilenceUsage)
	require.True(t,
		cmd.
			SilenceErrors)

	subs := map[string]bool{}
	for _, sub := range cmd.Commands() {
		subs[sub.Name()] = true
	}
	for _, name := range []string{"serve", "server", "migrate", "version", "health"} {
		require.True(t,
			subs[name])
	}
}

func TestContainsModeFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
		want bool
	}{
		{name: "empty args", args: nil, want: false},
		{name: "no mode flag", args: []string{"--verbose", "--port", "8080"}, want: false},
		{name: "standalone mode flag", args: []string{"--mode", "all"}, want: true},
		{name: "mode flag with equals", args: []string{"--mode=engine"}, want: true},
		{name: "mode flag in the middle", args: []string{"--verbose", "--mode", "api", "--port", "8080"}, want: true},
		{name: "mode flag with equals in the middle", args: []string{"--verbose", "--mode=api"}, want: true},
		{name: "partial match should not match", args: []string{"--modex"}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := containsModeFlag(tc.args)
			require.Equal(
				t, tc.
					want, got)
		})
	}
}

func TestNewServeCommand(t *testing.T) {
	t.Parallel()

	cmd := newServeCommand()
	require.Equal(
		t, "serve",
		cmd.Use)

	f := cmd.Flags().Lookup("mode")
	require.NotNil(t, f)
	require.Empty(
		t, f.DefValue)
}

func TestLogAuditDMLGuardStartup_UsesDMLRestrictedInterface(t *testing.T) {
	t.Parallel()

	checker := &auditDMLStartupChecker{}
	logAuditDMLGuardStartup(context.Background(), checker, nil)
	require.True(t,
		checker.
			called)
}

func TestNewVersionCommand(t *testing.T) {
	t.Parallel()

	cmd := newVersionCommand()
	require.Equal(
		t, "version",
		cmd.Use)

	f := cmd.Flags().Lookup("short")
	require.NotNil(t, f)
	require.Equal(
		t, "false",
		f.DefValue)
}

func TestNewVersionCommand_Execute(t *testing.T) {
	t.Parallel()

	cmd := newVersionCommand()
	cmd.SetArgs([]string{"--short"})
	require.NoError(t, cmd.
		Execute())
}

func TestNewVersionCommand_ExecuteLong(t *testing.T) {
	t.Parallel()

	cmd := newVersionCommand()
	cmd.SetArgs(nil)
	require.NoError(t, cmd.
		Execute())
}

func TestNormalizeLegacyArgs_Empty(t *testing.T) {
	t.Parallel()
	got := normalizeLegacyArgs(nil)
	require.Nil(t, got)
}

func TestNormalizeLegacyArgs_AllSubcommands(t *testing.T) {
	t.Parallel()

	for _, sub := range []string{"serve", "server", "migrate", "version", "health", "help"} {
		args := []string{sub, "--verbose"}
		got := normalizeLegacyArgs(args)
		require.Equal(
			t, sub,
			got[0])
	}
}

func TestNormalizeLegacyArgs_UnknownNonFlag(t *testing.T) {
	t.Parallel()

	got := normalizeLegacyArgs([]string{"unknown-cmd"})
	require.False(
		t, len(got) != 1 || got[0] != "unknown-cmd",
	)
}

// migrate.go: parsePositiveInt

func TestParsePositiveInt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		want    int
		wantErr bool
	}{
		{name: "valid small number", input: "1", want: 1},
		{name: "valid larger number", input: "42", want: 42},
		{name: "valid large number", input: "9999", want: 9999},
		{name: "zero", input: "0", wantErr: true},
		{name: "negative", input: "-3", wantErr: true},
		{name: "non-numeric", input: "abc", wantErr: true},
		{name: "empty string", input: "", wantErr: true},
		{name: "float string", input: "1.5", wantErr: true},
		{name: "trailing suffix", input: "1xyz", wantErr: true},
		{name: "leading spaces with number", input: " 5", want: 5},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := parsePositiveInt(tc.input)
			if tc.wantErr {
				require.Error(
					t, err,
				)

				return
			}
			require.NoError(t, err)
			require.Equal(
				t, tc.
					want, got)
		})
	}
}

func TestValidateMigrationDatabaseURLRejectsDisableSSLInProduction_DB067(t *testing.T) {
	t.Parallel()

	err := validateMigrationDatabaseURL("DATABASE_URL", "postgres://localhost/strait?sslmode=disable", "production", false)
	require.Error(
		t, err,
	)
	require.Contains(t,
		err.
			Error(), "sslmode=disable")
}

func TestValidateMigrationDatabaseURLAllowsDisableSSLInDevelopment(t *testing.T) {
	t.Parallel()
	require.NoError(t, validateMigrationDatabaseURL(
		"DATABASE_URL", "postgres://localhost/strait?sslmode=disable",

		"development", false))
	require.Error(t, validateMigrationDatabaseURL(
		"DATABASE_URL", "postgres://localhost/strait?sslmode=disable",

		"", false))
}

// TestValidateMigrationDatabaseURLSharesConfigRules guards that the migration
// path uses the shared config validator: it accepts the "dev" alias and rejects
// an absent sslmode in production (which would default to libpq "prefer").
func TestValidateMigrationDatabaseURLSharesConfigRules(t *testing.T) {
	t.Parallel()
	require.NoError(t, validateMigrationDatabaseURL(
		"DATABASE_URL", "postgres://localhost/strait?sslmode=disable", "dev", false))
	require.Error(t, validateMigrationDatabaseURL(
		"DATABASE_URL", "postgres://localhost/strait", "production", false))
	require.NoError(t, validateMigrationDatabaseURL(
		"DATABASE_URL", "postgres://localhost/strait?sslmode=require", "production", false))
}

func TestValidateMigrationDatabaseURLHonoursTheLocalOptOut(t *testing.T) {
	t.Parallel()
	require.NoError(t, validateMigrationDatabaseURL(
		"DATABASE_URL", "postgres://strait@postgres:5432/strait?sslmode=disable", "production", true))
	require.Error(t, validateMigrationDatabaseURL(
		"DATABASE_URL", "postgres://strait@db.example.com:5432/strait?sslmode=disable", "production", true))
}

// migrate.go: sanitizeMigrationName

func TestSanitizeMigrationName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "simple name", input: "add_users", want: "add_users"},
		{name: "spaces become underscores", input: "add users table", want: "add_users_table"},
		{name: "special chars removed", input: "add-users!@#table", want: "add_users_table"},
		{name: "unicode removed", input: "add_tabl\u00e9", want: "add_tabl"},
		{name: "multiple consecutive specials", input: "add---users", want: "add_users"},
		{name: "leading special chars stripped", input: "---add_users", want: "add_users"},
		{name: "trailing special chars stripped", input: "add_users---", want: "add_users"},
		{name: "empty input", input: "", want: ""},
		{name: "only special chars", input: "!@#$%^&*()", want: ""},
		{name: "mixed case preserved", input: "AddUsersTable", want: "AddUsersTable"},
		{name: "numbers preserved", input: "migration_001", want: "migration_001"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := sanitizeMigrationName(tc.input)
			require.Equal(
				t, tc.
					want, got)
		})
	}
}

// migrate.go: nextMigrationVersion

func TestNextMigrationVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		files []string
		want  int
	}{
		{
			name:  "empty directory",
			files: nil,
			want:  1,
		},
		{
			name:  "single migration pair",
			files: []string{"000001_init.up.sql", "000001_init.down.sql"},
			want:  2,
		},
		{
			name: "multiple migrations",
			files: []string{
				"000001_init.up.sql", "000001_init.down.sql",
				"000002_add_users.up.sql", "000002_add_users.down.sql",
				"000005_add_jobs.up.sql", "000005_add_jobs.down.sql",
			},
			want: 6,
		},
		{
			name:  "ignores non-migration files",
			files: []string{"000003_init.up.sql", "README.md", ".gitkeep"},
			want:  4,
		},
		{
			name:  "ignores malformed names",
			files: []string{"000003_init.up.sql", "bad_name.up.sql", "12345_short.up.sql"},
			want:  4,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			for _, f := range tc.files {
				require.NoError(t, os.
					WriteFile(filepath.
						Join(dir,
							f), []byte("-- test"), 0o600))
			}

			got, err := nextMigrationVersion(dir)
			require.NoError(t, err)
			require.Equal(
				t, tc.
					want, got)
		})
	}
}

func TestNextMigrationVersion_NonexistentDir(t *testing.T) {
	t.Parallel()

	_, err := nextMigrationVersion("/nonexistent/path/that/does/not/exist")
	require.Error(
		t, err,
	)
}

// migrate.go: command structure

func TestNewMigrateCommand_Structure(t *testing.T) {
	t.Parallel()

	cmd := newMigrateCommand()
	require.Equal(
		t, "migrate",
		cmd.Use)

	subs := map[string]bool{}
	for _, sub := range cmd.Commands() {
		subs[sub.Name()] = true
	}
	for _, name := range []string{"up", "down", "status", "create"} {
		require.True(t,
			subs[name])
	}
}

func TestNewMigrateDownCommand_YesFlag(t *testing.T) {
	t.Parallel()

	cmd := newMigrateCommand()
	down := findSubcommand(cmd, "down")
	require.NotNil(t, down)

	f := down.Flags().Lookup("yes")
	require.NotNil(t, f)
	require.Equal(
		t, "false",
		f.DefValue)
}

// server.go

func TestNewServerCommand_Structure(t *testing.T) {
	t.Parallel()

	cmd := newServerCommand()
	require.Equal(
		t, "server",
		cmd.Use)

	subs := map[string]bool{}
	for _, sub := range cmd.Commands() {
		subs[sub.Name()] = true
	}
	require.True(t,
		subs["start"])
}

func TestNewServerStartCommand_ModeFlag(t *testing.T) {
	t.Parallel()

	cmd := newServerStartCommand()
	require.Equal(
		t, "start",
		cmd.Use)

	f := cmd.Flags().Lookup("mode")
	require.NotNil(t, f)
	require.Empty(
		t, f.DefValue)
}

// services.go: retrySleep

func TestRetrySleep_ReturnsAfterDelay(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	start := time.Now()
	err := retrySleep(ctx, 0)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.GreaterOrEqual(t, elapsed, 900*
		time.Millisecond,
	)

	// attempt=0 means 1s delay; allow generous tolerance for CI
}

func TestRetrySleep_CancelledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	err := retrySleep(ctx, 0)
	require.Error(
		t, err,
	)
}

func TestRetrySleep_NegativeAttempt(t *testing.T) {
	t.Parallel()

	// Negative attempt should be clamped to 0 via max(attempt, 0),
	// resulting in a 1s delay. Just verify it does not panic.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	err := retrySleep(ctx, -5)
	require.NoError(t, err)
}

type auditDMLStartupChecker struct {
	called bool
}

func (c *auditDMLStartupChecker) AuditEventsDMLRestricted(context.Context) (bool, error) {
	c.called = true
	return true, nil
}

// services.go: typed-nil guards for the optional usage seams

func TestNilSafeCostService_NilInput(t *testing.T) {
	t.Parallel()

	var typed *usage.CostService
	require.Nil(t, nilSafeCostService(typed))
}

func TestNilSafeAnomalyService_NilInput(t *testing.T) {
	t.Parallel()

	var typed *insights.Service
	require.Nil(t, nilSafeAnomalyService(typed))
}

func TestBudgetAdmission_NilJobAdmits(t *testing.T) {
	t.Parallel()

	release, err := budgetAdmission{}.AdmitRun(context.Background(), nil, nil)
	require.NoError(t, err)
	require.Nil(t, release)
}

// budgetLookups records which budgets an admission reads. Any other method of BudgetData panics on the nil
// interface it embeds, so the test sees every read the admission makes.
type budgetLookups struct {
	usage.BudgetData

	projects []string
	jobs     []string
}

var errBudgetsUnread = errors.New("budgets could not be read")

func (b *budgetLookups) CostBudgetsForJob(_ context.Context, scope store.ProjectScope, jobID string) (domain.CostBudgetSet, error) {
	b.projects = append(b.projects, scope.ProjectID())
	b.jobs = append(b.jobs, jobID)
	return domain.CostBudgetSet{}, errBudgetsUnread
}

// A workflow run is admitted with no job (worker.admitWorkflowCall): its project and budget scope come from the
// run, it reads no job budget, and the claim does not dereference the missing job.
func TestBudgetAdmission_WorkflowRunTakesItsProjectFromTheRun(t *testing.T) {
	t.Parallel()

	data := &budgetLookups{}
	admission := budgetAdmission{budgets: usage.NewBudgets(data, slog.Default())}
	run := &domain.JobRun{
		ID: "00000000-0000-0000-0000-0000000000a1", ProjectID: "00000000-0000-0000-0000-000000000001",
		JobID: "00000000-0000-0000-0000-0000000000f1", Kind: domain.RunKindWorkflow, ClaimGeneration: 2,
		Status: domain.RunStateRunning,
	}
	release, err := admission.AdmitRun(t.Context(), nil, run)
	require.ErrorIs(t, err, errBudgetsUnread, "the budgets of the workflow run's project were read")
	assert.Nil(t, release)
	assert.Equal(t, []string{run.ProjectID}, data.projects)
	assert.Equal(t, []string{""}, data.jobs, "a workflow run has no job budget")

	jobRun := &domain.JobRun{ID: run.ID, ProjectID: run.ProjectID, Kind: domain.RunKindJob}
	release, err = admission.AdmitRun(t.Context(), nil, jobRun)
	require.NoError(t, err)
	assert.Nil(t, release)
	assert.Len(t, data.projects, 1, "a job run with no job reads no budget")
}

// services.go: logWorkerShutdownStart / logWorkerShutdownComplete

func TestLogWorkerShutdownStart_NilLogger(t *testing.T) {
	t.Parallel()

	// Should not panic with nil logger -- it falls back to slog.Default().
	logWorkerShutdownStart(nil, time.Now(), 0, 5*time.Second)
}

func TestLogWorkerShutdownComplete_NilLogger(t *testing.T) {
	t.Parallel()

	logWorkerShutdownComplete(nil, nil, time.Now(), 0, "", nil)
}

func TestLogWorkerShutdownComplete_WithError(t *testing.T) {
	t.Parallel()

	// Should not panic when logging an error path with nil metrics.
	logWorkerShutdownComplete(nil, nil, time.Now(), 0, "", context.DeadlineExceeded)
}

func TestLogWorkerShutdownComplete_EmptyReasonDerivation(t *testing.T) {
	t.Parallel()

	// When reason is empty, the function derives it from the error.
	// Just verify no panic.
	logWorkerShutdownComplete(nil, nil, time.Now(), 3, "", nil)
}

// helpers

func findSubcommand(parent interface{ Commands() []*cobra.Command }, name string) *cobra.Command {
	for _, sub := range parent.Commands() {
		if sub.Name() == name {
			return sub
		}
	}
	return nil
}
