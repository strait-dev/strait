//go:build !integration

package clickhouse

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

type analyticsCall struct {
	name string
	run  func(s *AnalyticsStore, project string) (any, error)
}

// listAnalyticsCalls are the analytics queries that return a list. Each is
// called with valid arguments so the query reaches the database.
func listAnalyticsCalls() []analyticsCall {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(48 * time.Hour)
	ctx := context.Background()
	return []analyticsCall{
		{"GetCostTrends", func(s *AnalyticsStore, p string) (any, error) { return s.GetCostTrends(ctx, p, from, to) }},
		{"GetTopCosts", func(s *AnalyticsStore, p string) (any, error) { return s.GetTopCosts(ctx, p, from, to, 5) }},
		{"GetRunTimeline", func(s *AnalyticsStore, p string) (any, error) { return s.GetRunTimeline(ctx, p, from, to, "day") }},
		{"GetRunDurationDistribution", func(s *AnalyticsStore, p string) (any, error) {
			return s.GetRunDurationDistribution(ctx, p, from, to)
		}},
		{"GetRunsByTrigger", func(s *AnalyticsStore, p string) (any, error) { return s.GetRunsByTrigger(ctx, p, from, to) }},
		{"GetJobHistory", func(s *AnalyticsStore, p string) (any, error) {
			return s.GetJobHistory(ctx, p, "job-1", from, to, "day")
		}},
		{"GetJobComparison", func(s *AnalyticsStore, p string) (any, error) {
			return s.GetJobComparison(ctx, p, []string{"job-1", "job-2"}, from, to)
		}},
		{"GetJobReliability", func(s *AnalyticsStore, p string) (any, error) { return s.GetJobReliability(ctx, p, from, to, 5) }},
		{"GetRunsByVersion", func(s *AnalyticsStore, p string) (any, error) { return s.GetRunsByVersion(ctx, p, "job-1", from, to) }},
		{"GetJobCostRanking", func(s *AnalyticsStore, p string) (any, error) { return s.GetJobCostRanking(ctx, p, from, to, 5) }},
		{"GetTopFailingJobs", func(s *AnalyticsStore, p string) (any, error) { return s.GetTopFailingJobs(ctx, p, from, to, 5) }},
		{"GetTagSummary", func(s *AnalyticsStore, p string) (any, error) { return s.GetTagSummary(ctx, p, from, to, 5) }},
		{"GetTopFailingTags", func(s *AnalyticsStore, p string) (any, error) { return s.GetTopFailingTags(ctx, p, from, to, 5) }},
		{"GetTagCost", func(s *AnalyticsStore, p string) (any, error) { return s.GetTagCost(ctx, p, from, to, 5) }},
		{"GetPipelineStepDurations", func(s *AnalyticsStore, p string) (any, error) {
			return s.GetPipelineStepDurations(ctx, p, "wf-1", from, to)
		}},
		{"GetPipelineCompletionRates", func(s *AnalyticsStore, p string) (any, error) {
			return s.GetPipelineCompletionRates(ctx, p, from, to, "day")
		}},
		{"GetWebhookDeliveryStats", func(s *AnalyticsStore, p string) (any, error) { return s.GetWebhookDeliveryStats(ctx, p, from, to) }},
		{"GetWebhookEndpointHealth", func(s *AnalyticsStore, p string) (any, error) {
			return s.GetWebhookEndpointHealth(ctx, p, from, to, "day")
		}},
		{"GetTopFailingWebhooks", func(s *AnalyticsStore, p string) (any, error) {
			return s.GetTopFailingWebhooks(ctx, p, from, to, 5)
		}},
		{"GetEventVolume", func(s *AnalyticsStore, p string) (any, error) { return s.GetEventVolume(ctx, p, from, to, "day") }},
		{"GetCostByTrigger", func(s *AnalyticsStore, p string) (any, error) { return s.GetCostByTrigger(ctx, p, from, to) }},
	}
}

func emptyScript(n int) []scriptedQuery {
	return make([]scriptedQuery, n)
}

func TestINS026_EmptyWindowReturnsEmptyListsNotErrors(t *testing.T) {
	t.Parallel()

	for _, call := range listAnalyticsCalls() {
		t.Run("INS-026 "+call.name+" with no data returns an empty list", func(t *testing.T) {
			t.Parallel()
			state := &scriptedSQLState{queries: emptyScript(4)}
			s := NewAnalyticsStore(newScriptedClient(t, state), nil)

			got, err := call.run(s, "proj-a")
			require.NoError(t, err)
			v := reflect.ValueOf(got)
			require.Equal(t, reflect.Slice, v.Kind())
			require.False(t, v.IsNil(), "an empty window is [] and never null")
			assert.Zero(t, v.Len())

			encoded, err := json.Marshal(got)
			require.NoError(t, err)
			assert.Equal(t, "[]", string(encoded))
		})
	}

	t.Run("INS-026 the run summary of an empty window is all zeros", func(t *testing.T) {
		t.Parallel()
		state := &scriptedSQLState{queries: []scriptedQuery{
			q(int64(0), int64(0), int64(0), int64(0), 0.0, 0.0, 0.0, 0.0),
		}}
		s := NewAnalyticsStore(newScriptedClient(t, state), nil)
		from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

		got, err := s.GetRunSummary(context.Background(), "proj-a", from, from.Add(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, store.RunSummary{}, *got)
	})
}

func TestINS028_EveryAnalyticsQueryIsScopedToTheCallerProject(t *testing.T) {
	t.Parallel()

	for _, call := range listAnalyticsCalls() {
		t.Run("INS-028 "+call.name+" binds the caller project and no other", func(t *testing.T) {
			t.Parallel()
			state := &scriptedSQLState{queries: emptyScript(4)}
			s := NewAnalyticsStore(newScriptedClient(t, state), nil)

			_, err := call.run(s, "proj-a")
			require.NoError(t, err)

			require.NotEmpty(t, state.statements)
			for _, st := range state.statements {
				assert.Contains(t, st.sql, "project_id", "query must filter by project")
				require.NotEmpty(t, st.args)
				assert.Contains(t, st.args, any("proj-a"))
				assert.NotContains(t, st.args, any("proj-b"))
			}
		})
	}

	t.Run("INS-028 no query in the analytics source is written without a project filter", func(t *testing.T) {
		t.Parallel()
		src, err := os.ReadFile("analytics.go")
		require.NoError(t, err)
		literals := regexp.MustCompile("(?s)`([^`]*)`").FindAllStringSubmatch(string(src), -1)
		checked := 0
		for _, m := range literals {
			if !strings.Contains(m[1], "FROM ") {
				continue
			}
			checked++
			assert.Contains(t, m[1], "project_id", "query lacks a project filter:\n%s", m[1])
		}
		assert.GreaterOrEqual(t, checked, 30)
	})
}

func TestINS010_PipelineStepDurationsAndCompletionRates(t *testing.T) {
	t.Parallel()

	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(48 * time.Hour)

	t.Run("INS-010 step durations come back per step with the failure rate", func(t *testing.T) {
		t.Parallel()
		state := &scriptedSQLState{queries: []scriptedQuery{
			qRows(
				row("charge", 1200.0, 3000.0, int64(40), 0.05),
				row("notify", 300.0, 500.0, int64(40), 0.0),
			),
		}}
		s := NewAnalyticsStore(newScriptedClient(t, state), nil)

		got, err := s.GetPipelineStepDurations(context.Background(), "proj-a", "wf-1", from, to)
		require.NoError(t, err)
		assert.Equal(t, []store.StepDuration{
			{StepRef: "charge", AvgMs: 1200, P95Ms: 3000, Count: 40, FailureRate: 0.05},
			{StepRef: "notify", AvgMs: 300, P95Ms: 500, Count: 40},
		}, got)
		assert.Contains(t, state.statements[0].sql, "pipeline_step_analytics")
		assert.Contains(t, state.statements[0].sql, "GROUP BY step_ref")
		assert.Equal(t, []any{"proj-a", "wf-1"}, []any{state.statements[0].args[0], state.statements[0].args[1]})
	})

	t.Run("INS-010 completion rates are grouped by the requested bucket", func(t *testing.T) {
		t.Parallel()
		for bucket, fn := range map[string]string{"hour": "toStartOfHour", "day": "toStartOfDay"} {
			period := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
			state := &scriptedSQLState{queries: []scriptedQuery{
				qRows(row(period, int64(9), int64(1), int64(0))),
			}}
			s := NewAnalyticsStore(newScriptedClient(t, state), nil)

			got, err := s.GetPipelineCompletionRates(context.Background(), "proj-a", from, to, bucket)
			require.NoError(t, err)
			assert.Equal(t, []store.PipelineCompletionBucket{
				{Period: period.Format(time.RFC3339), Completed: 9, Failed: 1},
			}, got)
			assert.Contains(t, state.statements[0].sql, fn)
			assert.Contains(t, state.statements[0].sql, "pipeline_run_analytics")
		}
	})
}

func TestINS021_UnknownBucketFallsBackToDayAtTheStore(t *testing.T) {
	t.Parallel()

	t.Run("INS-021 the store groups an unknown bucket by day; the API refuses it first", func(t *testing.T) {
		t.Parallel()
		state := &scriptedSQLState{queries: emptyScript(1)}
		s := NewAnalyticsStore(newScriptedClient(t, state), nil)
		from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

		_, err := s.GetPipelineCompletionRates(context.Background(), "proj-a", from, from.Add(48*time.Hour), "week")
		require.NoError(t, err)
		assert.Contains(t, state.statements[0].sql, "toStartOfDay")
		assert.NotContains(t, state.statements[0].sql, "toStartOfHour")
	})
}
