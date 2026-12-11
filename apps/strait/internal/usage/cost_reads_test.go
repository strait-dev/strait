package usage

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func exportPeriod() ExportPeriod {
	return ExportPeriod{
		From: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2026, 1, 31, 0, 0, 0, 0, time.UTC),
	}
}

func exportRows(t *testing.T, store CostStore) [][]string {
	t.Helper()
	data, err := ExportCSV(context.Background(), store, "org-1", exportPeriod())
	require.NoError(t, err)
	rows, err := csv.NewReader(strings.NewReader(string(data))).ReadAll()
	require.NoError(t, err)
	return rows
}

func newBoundedStore(rows ...CostRecord) *boundedFakeStore {
	return &boundedFakeStore{fakeCostStore: newFakeCostStore(), rows: rows}
}

func TestExportCSV(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("USE-113 an empty period exports only the header", func(t *testing.T) {
		t.Parallel()

		rows := exportRows(t, newBoundedStore())

		require.Len(t, rows, 1)
		assert.Equal(t, []string{"date", "project", "runs", "orchestration_cost_usd", "total_usd", "reported_cost_usd"}, rows[0])
	})

	t.Run("USE-113 each cost row exports its date, project, runs, and cost in dollars", func(t *testing.T) {
		t.Parallel()

		rows := exportRows(t, newBoundedStore(
			CostRecord{ProjectID: "proj-a", PeriodDate: time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC), RunsCount: 42, ComputeCostMicro: 5_000_000},
			CostRecord{ProjectID: "proj-b", PeriodDate: time.Date(2026, 1, 16, 0, 0, 0, 0, time.UTC), RunsCount: 7, ComputeCostMicro: 250, ReportedCostMicro: 9_000_000},
		))

		require.Len(t, rows, 3)
		assert.Equal(t, []string{"2026-01-15", "proj-a", "42", "5.000000", "5.000000", "0.000000"}, rows[1])
		assert.Equal(t, []string{"2026-01-16", "proj-b", "7", "0.000250", "0.000250", "9.000000"}, rows[2],
			"USE-061 reported cost has its own column and is not in the total")
	})

	t.Run("USE-113 a one day period is allowed", func(t *testing.T) {
		t.Parallel()

		day := time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC)

		_, err := ExportCSV(ctx, newBoundedStore(), "org-1", ExportPeriod{From: day, To: day})

		require.NoError(t, err)
	})

	t.Run("USE-114 a project id that starts a formula is neutralized with an apostrophe", func(t *testing.T) {
		t.Parallel()

		rows := exportRows(t, newBoundedStore(CostRecord{
			ProjectID: `=HYPERLINK("https://attacker.test")`, PeriodDate: time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC), RunsCount: 1,
		}))

		assert.True(t, strings.HasPrefix(rows[1][1], "'="), rows[1][1])
	})

	t.Run("USE-114 a formula hidden behind invisible characters is neutralized", func(t *testing.T) {
		t.Parallel()

		for name, projectID := range map[string]string{
			"bom_equals":        "\uFEFF=HYPERLINK(\"https://attacker.test\")",
			"zwsp_plus":         "\u200b+SUM(1,1)",
			"lrm_minus":         "\u200e-1+1",
			"combining_mark_at": "\u0301@cmd",
			"space_then_equals": " =cmd",
			"tab_then_equals":   "\t=cmd",
			"nul_then_equals":   "\x00=cmd",
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				rows := exportRows(t, newBoundedStore(CostRecord{
					ProjectID: projectID, PeriodDate: time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC), RunsCount: 1,
				}))

				assert.True(t, strings.HasPrefix(rows[1][1], "'"), "%q", rows[1][1])
			})
		}
	})

	t.Run("USE-114 an invisible prefix on a harmless id is left alone", func(t *testing.T) {
		t.Parallel()

		projectID := "\uFEFFproject-benign"

		rows := exportRows(t, newBoundedStore(CostRecord{
			ProjectID: projectID, PeriodDate: time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC), RunsCount: 1,
		}))

		assert.Equal(t, projectID, rows[1][1])
	})

	t.Run("USE-114 a period over 370 days is rejected before any query", func(t *testing.T) {
		t.Parallel()

		store := newBoundedStore()

		_, err := ExportCSV(ctx, store, "org-1", ExportPeriod{
			From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		})

		require.Error(t, err)
		assert.Zero(t, store.limitAsked)
	})

	t.Run("USE-114 a missing or reversed period is rejected", func(t *testing.T) {
		t.Parallel()

		store := newBoundedStore()
		_, err := ExportCSV(ctx, store, "org-1", ExportPeriod{})
		require.Error(t, err)

		_, err = ExportCSV(ctx, store, "org-1", ExportPeriod{
			From: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		})
		require.Error(t, err)
	})

	t.Run("USE-114 more than the row cap is refused after asking for one extra row", func(t *testing.T) {
		t.Parallel()

		rows := make([]CostRecord, maxUsageExportRows+1)
		for i := range rows {
			rows[i] = CostRecord{ProjectID: fmt.Sprintf("proj-%05d", i), PeriodDate: time.Date(2026, 1, 1+(i%31), 0, 0, 0, 0, time.UTC), RunsCount: 1}
		}
		store := newBoundedStore(rows...)

		_, err := ExportCSV(ctx, store, "org-1", exportPeriod())

		require.ErrorIs(t, err, ErrUsageExportTooLarge)
		assert.Equal(t, maxUsageExportRows+1, store.limitAsked)
	})

	t.Run("USE-114 a store without a bounded read is refused", func(t *testing.T) {
		t.Parallel()

		_, err := ExportCSV(ctx, newFakeCostStore(), "org-1", exportPeriod())

		require.ErrorIs(t, err, ErrUsageExportRequiresBoundedDB)
	})

	t.Run("a read failure is returned wrapped", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("boom")
		store := &failingBoundedStore{err: boom}

		_, err := ExportCSV(ctx, store, "org-1", exportPeriod())

		require.ErrorIs(t, err, boom)
	})
}

type failingBoundedStore struct {
	fakeCostStore

	err error
}

func (f *failingBoundedStore) GetOrgCostForPeriodLimited(context.Context, string, time.Time, time.Time, int) ([]CostRecord, error) {
	return nil, f.err
}

func TestMicroToUSDString(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 micro dollars render with six decimals", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, "0.000000", microToUSDString(0))
		assert.Equal(t, "0.000001", microToUSDString(1))
		assert.Equal(t, "1.500000", microToUSDString(1_500_000))
		assert.Equal(t, "-2.000000", microToUSDString(-2_000_000))
	})
}

func TestGetProjectCosts(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 31, 0, 0, 0, 0, time.UTC)

	t.Run("USE-113 an org with no cost rows has no project entries", func(t *testing.T) {
		t.Parallel()

		entries, err := GetProjectCosts(ctx, newFakeCostStore(), "org-1", from, to)

		require.NoError(t, err)
		assert.Empty(t, entries)
	})

	t.Run("USE-113 rows aggregate per project", func(t *testing.T) {
		t.Parallel()

		store := newFakeCostStore()
		day := time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
		store.orgCost["org-1"] = []CostRecord{
			{ProjectID: "proj-a", PeriodDate: day, RunsCount: 10, ComputeCostMicro: 1000},
			{ProjectID: "proj-a", PeriodDate: day.AddDate(0, 0, 1), RunsCount: 5, ComputeCostMicro: 2000},
			{ProjectID: "proj-b", PeriodDate: day, RunsCount: 3, ComputeCostMicro: 800},
		}

		entries, err := GetProjectCosts(ctx, store, "org-1", from, to)

		require.NoError(t, err)
		byProject := map[string]ProjectCostEntry{}
		for _, e := range entries {
			byProject[e.ProjectID] = e
		}
		require.Len(t, byProject, 2)
		assert.Equal(t, ProjectCostEntry{ProjectID: "proj-a", Name: "proj-a", Runs: 15, SpendMicro: 3000, TotalMicro: 3000}, byProject["proj-a"])
		assert.Equal(t, ProjectCostEntry{ProjectID: "proj-b", Name: "proj-b", Runs: 3, SpendMicro: 800, TotalMicro: 800}, byProject["proj-b"])
	})

	t.Run("USE-061 USE-113 reported cost is summed on its own and never into the spend", func(t *testing.T) {
		t.Parallel()

		store := newFakeCostStore()
		day := time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
		store.orgCost["org-1"] = []CostRecord{
			{ProjectID: "proj-a", PeriodDate: day, RunsCount: 1, ComputeCostMicro: 20, ReportedCostMicro: 500},
			{ProjectID: "proj-a", PeriodDate: day.AddDate(0, 0, 1), ReportedCostMicro: 300},
		}

		entries, err := GetProjectCosts(ctx, store, "org-1", from, to)

		require.NoError(t, err)
		assert.Equal(t, []ProjectCostEntry{{
			ProjectID: "proj-a", Name: "proj-a", Runs: 1, SpendMicro: 20, TotalMicro: 20, ReportedCostMicro: 800,
		}}, entries)
	})

	t.Run("USE-113 another org's rows never appear", func(t *testing.T) {
		t.Parallel()

		store := newFakeCostStore()
		store.orgCost["org-2"] = []CostRecord{{ProjectID: "proj-x", PeriodDate: time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC), RunsCount: 9}}

		entries, err := GetProjectCosts(ctx, store, "org-1", from, to)

		require.NoError(t, err)
		assert.Empty(t, entries)
	})

	t.Run("a read failure is returned wrapped", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("boom")
		store := newFakeCostStore()
		store.orgCostErr = boom

		_, err := GetProjectCosts(ctx, store, "org-1", from, to)

		require.ErrorIs(t, err, boom)
	})
}

func TestCostService_GetCostHistory(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)

	t.Run("USE-113 USE-061 history has one entry per day, zero filled, with same day rows summed", func(t *testing.T) {
		t.Parallel()

		store := newFakeCostStore()
		store.orgCost["org-1"] = []CostRecord{
			{ProjectID: "proj-a", PeriodDate: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), RunsCount: 2, ComputeCostMicro: 40},
			{ProjectID: "proj-b", PeriodDate: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), RunsCount: 1, ComputeCostMicro: 20, ReportedCostMicro: 500},
			{ProjectID: "proj-a", PeriodDate: time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC), ReportedCostMicro: 70},
		}
		svc := NewCostService(store)

		got, err := svc.GetCostHistory(ctx, "org-1", from, to)

		require.NoError(t, err)
		assert.Equal(t, []CostHistoryEntry{
			{Date: "2026-01-01"},
			{Date: "2026-01-02", RunsCount: 3, SpendMicro: 60, ReportedCostMicro: 500},
			{Date: "2026-01-03", ReportedCostMicro: 70},
			{Date: "2026-01-04"},
		}, got)
	})

	t.Run("a read failure is returned wrapped", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("boom")
		store := newFakeCostStore()
		store.orgCostErr = boom
		svc := NewCostService(store)

		_, err := svc.GetCostHistory(ctx, "org-1", from, to)

		require.ErrorIs(t, err, boom)
	})
}

func TestExportCSVEscapesFormulaCells(t *testing.T) {
	t.Parallel()

	t.Run("SEC-042 a project id that is a formula is escaped in the usage export", func(t *testing.T) {
		t.Parallel()

		rows := exportRows(t, newBoundedStore(
			CostRecord{ProjectID: "=HYPERLINK(\"https://evil.example\")", PeriodDate: time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC), RunsCount: 1, ComputeCostMicro: 1},
			CostRecord{ProjectID: "@SUM(1+1)", PeriodDate: time.Date(2026, 1, 16, 0, 0, 0, 0, time.UTC), RunsCount: 1, ComputeCostMicro: 1},
			CostRecord{ProjectID: "+cmd", PeriodDate: time.Date(2026, 1, 17, 0, 0, 0, 0, time.UTC), RunsCount: 1, ComputeCostMicro: 1},
			CostRecord{ProjectID: "-1", PeriodDate: time.Date(2026, 1, 18, 0, 0, 0, 0, time.UTC), RunsCount: 1, ComputeCostMicro: 1},
		))

		require.Len(t, rows, 5)
		for _, row := range rows[1:] {
			assert.True(t, strings.HasPrefix(row[1], "'"), "project cell %q must be escaped", row[1])
		}
	})
}
