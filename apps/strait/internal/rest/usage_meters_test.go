package rest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/usage"
)

func newMetersServer(t *testing.T, store *usage.MemoryStore, limits string) *Server {
	t.Helper()
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{
		Store:  store,
		Limits: parsed,
		Now:    func() time.Time { return time.Date(2026, 3, 15, 12, 0, 0, 0, time.UTC) },
	})
	require.NoError(t, err)
	orgs := map[string]string{"proj-A": "org-A", "proj-A2": "org-A", "proj-B": "org-B"}
	return newUsageTestServerFull(t, usageTestServerOpts{
		store:    withProjectOrgs(&APIStoreMock{}, orgs),
		usageSvc: svc,
	})
}

func getMeters(t *testing.T, srv *Server, query, callerProject string) (*httptest.ResponseRecorder, UsageMetersResponse) {
	t.Helper()
	req := apiKeyRequest(http.MethodGet, "/v2/usage/meters?"+query, "", callerProject)
	req.Header.Set("X-Project-Id", callerProject)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	var body UsageMetersResponse
	if w.Code == http.StatusOK {
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	}
	return w, body
}

func TestGetUsageMeters(t *testing.T) {
	t.Parallel()
	day := func(d int) time.Time { return time.Date(2026, 3, d, 9, 0, 0, 0, time.UTC) }

	t.Run("USE-121 totals and daily rows match the stored meters for the window", func(t *testing.T) {
		t.Parallel()
		store := usage.NewMemoryStore()
		require.NoError(t, store.Add(t.Context(), nil, "proj-A", usage.MeterRuns, day(2), 3))
		require.NoError(t, store.Add(t.Context(), nil, "proj-A", usage.MeterRuns, day(9), 4))
		require.NoError(t, store.Add(t.Context(), nil, "proj-A", usage.MeterComputeCost, day(9), 80))
		require.NoError(t, store.Add(t.Context(), nil, "proj-A", usage.MeterRuns, day(20), 100)) // outside the window
		srv := newMetersServer(t, store, "")

		w, body := getMeters(t, srv, "project_id=proj-A&from=2026-03-01&to=2026-03-10", "proj-A")

		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, "2026-03-01", body.From)
		assert.Equal(t, "2026-03-10", body.To)
		totals := map[string]int64{}
		for _, m := range body.Meters {
			totals[m.Meter] = m.Amount
		}
		assert.Equal(t, map[string]int64{"runs": 7, "turns": 0, "actions": 0, "compute_cost": 80, "token_cost": 0, "reported_cost": 0}, totals)
		assert.Len(t, body.Daily, 3)
		assert.Empty(t, body.Limits)
	})

	t.Run("USE-121 an empty window returns zeros for every meter", func(t *testing.T) {
		t.Parallel()
		srv := newMetersServer(t, usage.NewMemoryStore(), "")

		w, body := getMeters(t, srv, "project_id=proj-A&from=2026-03-01&to=2026-03-02", "proj-A")

		require.Equal(t, http.StatusOK, w.Code)
		require.Len(t, body.Meters, len(usage.Meters()))
		for _, m := range body.Meters {
			assert.Zero(t, m.Amount, m.Meter)
		}
		assert.Empty(t, body.Daily)
	})

	t.Run("with no dates the window is the month to date", func(t *testing.T) {
		t.Parallel()
		store := usage.NewMemoryStore()
		require.NoError(t, store.Add(t.Context(), nil, "proj-A", usage.MeterRuns, day(1), 5))
		srv := newMetersServer(t, store, "")

		w, body := getMeters(t, srv, "project_id=proj-A", "proj-A")

		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, time.Now().UTC().Format("2006-01")+"-01", body.From)
		assert.Equal(t, time.Now().UTC().Format(time.DateOnly), body.To)
	})

	t.Run("limits show the period standing", func(t *testing.T) {
		t.Parallel()
		store := usage.NewMemoryStore()
		require.NoError(t, store.Add(t.Context(), nil, "proj-A", usage.MeterRuns, day(10), 30))
		srv := newMetersServer(t, store, `{"default":{"runs_per_month":100}}`)

		w, body := getMeters(t, srv, "project_id=proj-A&from=2026-03-01&to=2026-03-31", "proj-A")

		require.Equal(t, http.StatusOK, w.Code)
		require.Len(t, body.Limits, 1)
		got := body.Limits[0]
		assert.Equal(t, "runs_per_month", got.Key)
		assert.Equal(t, "runs", got.Meter)
		assert.Equal(t, "month", got.Period)
		assert.Equal(t, int64(100), got.Limit)
		assert.Equal(t, int64(30), got.Used)
		assert.Equal(t, int64(70), got.Remaining)
		assert.True(t, got.ResetAt.Equal(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)))
	})

	t.Run("USE-121 another organization's project is not readable and not read", func(t *testing.T) {
		t.Parallel()
		store := usage.NewMemoryStore()
		require.NoError(t, store.Add(t.Context(), nil, "proj-B", usage.MeterRuns, day(2), 9))
		srv := newMetersServer(t, store, "")

		w, _ := getMeters(t, srv, "project_id=proj-B", "proj-A")

		assert.Equal(t, http.StatusForbidden, w.Code)
		assert.NotContains(t, w.Body.String(), "meters", "no usage body for a cross-organization project")
	})

	t.Run("bad input is a 400", func(t *testing.T) {
		t.Parallel()
		srv := newMetersServer(t, usage.NewMemoryStore(), "")

		for name, query := range map[string]string{
			"missing project": "from=2026-03-01&to=2026-03-02",
			"only from":       "project_id=proj-A&from=2026-03-01",
			"bad date":        "project_id=proj-A&from=nope&to=2026-03-02",
			"reversed":        "project_id=proj-A&from=2026-03-05&to=2026-03-01",
		} {
			w, _ := getMeters(t, srv, query, "proj-A")
			assert.Equal(t, http.StatusBadRequest, w.Code, name)
		}
	})

	t.Run("REST-089 a usage store outage is 503 service_degraded", func(t *testing.T) {
		t.Parallel()
		store := usage.NewMemoryStore()
		store.FailWith(assert.AnError)
		srv := newMetersServer(t, store, "")

		w, _ := getMeters(t, srv, "project_id=proj-A&from=2026-03-01&to=2026-03-02", "proj-A")

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.Contains(t, w.Body.String(), "service_degraded")
		assert.NotContains(t, w.Body.String(), assert.AnError.Error())
	})

	t.Run("without a usage service the route answers 501", func(t *testing.T) {
		t.Parallel()
		srv := newUsageTestServerFull(t, usageTestServerOpts{store: withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A"})})

		w, _ := getMeters(t, srv, "project_id=proj-A", "proj-A")

		assert.Equal(t, http.StatusNotImplemented, w.Code)
	})
}

func TestCheckPipelineStepLimit(t *testing.T) {
	t.Parallel()

	newServer := func(limits string) *Server {
		parsed, err := usage.ParseLimits(limits)
		require.NoError(t, err)
		svc, err := usage.New(usage.Options{Store: usage.NewMemoryStore(), Limits: parsed})
		require.NoError(t, err)
		return &Server{usageReader: svc}
	}

	t.Run("PIPE-015 exactly the configured limit is accepted", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, newServer(`{"default":{"pipeline_steps":20}}`).checkPipelineStepLimit("p1", 20))
	})

	t.Run("PIPE-015 one over is 429 and names the limit", func(t *testing.T) {
		t.Parallel()
		err := newServer(`{"default":{"pipeline_steps":20}}`).checkPipelineStepLimit("p1", 21)
		var typed *typedAPIError
		require.ErrorAs(t, err, &typed)
		assert.Equal(t, http.StatusTooManyRequests, typed.GetStatus())
		assert.Equal(t, "pipeline_steps", typed.apiError.Kind)
		require.NotNil(t, typed.apiError.Limit)
		assert.Equal(t, int64(20), *typed.apiError.Limit)
	})

	t.Run("a project with no configured limit keeps only the fixed cap", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, newServer(`{"projects":{"other":{"pipeline_steps":1}}}`).checkPipelineStepLimit("p1", 900))
	})
}
