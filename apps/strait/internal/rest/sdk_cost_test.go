package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

type costReportService struct {
	BudgetService

	result usage.CostReportResult
	err    error

	scopes  []string
	reports []usage.CostReport
}

func (c *costReportService) ReportRunCost(_ context.Context, scope store.ProjectScope, report usage.CostReport) (usage.CostReportResult, error) {
	c.scopes = append(c.scopes, scope.ProjectID())
	c.reports = append(c.reports, report)
	return c.result, c.err
}

type terminalRunRecorder struct {
	PipelineCallback

	ended   []domain.RunStateName
	results []json.RawMessage
}

func (r *terminalRunRecorder) OnJobRunTerminal(_ context.Context, run *domain.JobRun) error {
	r.ended, r.results = append(r.ended, run.Status), append(r.results, run.Result)
	return nil
}

// TestSDKCost pins the cost report route: it acts only for the run and attempt of the run
// token, and tells a run that passed its budget to stop.
func TestSDKCost(t *testing.T) {
	t.Parallel()

	running := usage.CostReportResult{
		RunMicroUSD: 40, PreviousState: domain.RunStateRunning, State: domain.RunStateRunning,
	}
	send := func(t *testing.T, service *costReportService, tokenAttempt int, request func(*testing.T) *http.Request) (
		*httptest.ResponseRecorder, *terminalRunRecorder,
	) {
		t.Helper()
		var reads atomic.Int32
		ms := &APIStoreMock{
			GetRunFunc: func(context.Context, string) (*domain.JobRun, error) {
				reads.Add(1)
				return &domain.JobRun{ID: "run-1", ProjectID: "proj-1", Status: service.result.State}, nil
			},
		}
		ms.SetRunTokenStateFunc(func(context.Context, string) (domain.RunStateName, int, string, error) {
			return domain.RunStateRunning, tokenAttempt, "proj-1", nil
		})
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
		callbacks := &terminalRunRecorder{}
		srv.budgetService, srv.pipelineCallback = service, callbacks
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, request(t))
		return w, callbacks
	}
	report := func(body string) func(*testing.T) *http.Request {
		return func(t *testing.T) *http.Request {
			t.Helper()
			return sdkRequest(t, http.MethodPost, "/v2/sdk/runs/run-1/cost", "run-1", body)
		}
	}
	decode := func(t *testing.T, w *httptest.ResponseRecorder) SDKCostResponse {
		t.Helper()
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var body SDKCostResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		return body
	}

	t.Run("USE-061 a report is recorded for the token's run, attempt, and project", func(t *testing.T) {
		t.Parallel()
		service := &costReportService{result: running}

		w, callbacks := send(t, service, 1, report(`{"cost_microusd":40}`))

		assert.Equal(t, SDKCostResponse{RunCostMicroUSD: 40, Status: domain.RunStateRunning}, decode(t, w))
		assert.Equal(t, []usage.CostReport{{RunID: "run-1", Attempt: 1, Claim: testTokenClaim, TotalMicroUSD: 40}}, service.reports)
		assert.Equal(t, []string{"proj-1"}, service.scopes)
		assert.Empty(t, callbacks.ended)
	})

	t.Run("USE-061 a run that passed a block budget is told to stop and settles its pipeline step", func(t *testing.T) {
		t.Parallel()
		service := &costReportService{
			result: usage.CostReportResult{
				RunMicroUSD: 101, PreviousState: domain.RunStateRunning, State: domain.RunStateDeadLetter,
			},
			err: usage.NewBudgetExhausted(usage.ReasonBudgetReached, "b1"),
		}

		w, callbacks := send(t, service, 1, report(`{"cost_microusd":101}`))

		assert.Equal(t, SDKCostResponse{
			RunCostMicroUSD: 101, Status: domain.RunStateDeadLetter, Stop: true,
			Reason: usage.ReasonBudgetReached, BudgetIDs: []string{"b1"},
		}, decode(t, w))
		assert.Equal(t, []domain.RunStateName{domain.RunStateDeadLetter}, callbacks.ended)
	})

	t.Run("USE-061 a held run is told to stop and is not treated as ended", func(t *testing.T) {
		t.Parallel()
		service := &costReportService{
			result: usage.CostReportResult{
				RunMicroUSD: 101, PreviousState: domain.RunStateRunning, State: domain.RunStatePaused,
			},
			err: usage.NewBudgetHeld(usage.ReasonBudgetReached, "b1"),
		}

		w, callbacks := send(t, service, 1, report(`{"cost_microusd":101}`))

		body := decode(t, w)
		assert.True(t, body.Stop)
		assert.Equal(t, domain.RunStatePaused, body.Status)
		assert.Empty(t, callbacks.ended)
	})

	for name, tc := range map[string]struct {
		body         string
		err          error
		tokenAttempt int
		want         int
		reaches      bool
	}{
		"USE-061 a missing cost fails validation":             {body: `{}`, tokenAttempt: 1, want: http.StatusUnprocessableEntity},
		"USE-061 a refused value is a bad request":            {body: `{"cost_microusd":-1}`, err: usage.NewBudgetInvalid("negative"), tokenAttempt: 1, want: http.StatusBadRequest, reaches: true},
		"USE-061 a run that moved on is a conflict":           {body: `{"cost_microusd":1}`, err: store.ErrRunConflict, tokenAttempt: 1, want: http.StatusConflict, reaches: true},
		"USE-061 a failed write is a server error":            {body: `{"cost_microusd":1}`, err: errors.New("connection refused"), tokenAttempt: 1, want: http.StatusInternalServerError, reaches: true},
		"USE-061 a token of an earlier attempt is a conflict": {body: `{"cost_microusd":1}`, tokenAttempt: 2, want: http.StatusConflict},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			service := &costReportService{result: running, err: tc.err}

			w, _ := send(t, service, tc.tokenAttempt, report(tc.body))

			assert.Equal(t, tc.want, w.Code, w.Body.String())
			assert.Equal(t, tc.reaches, len(service.reports) == 1)
		})
	}

	t.Run("USE-061 a report past the project's cap is a typed bad request", func(t *testing.T) {
		t.Parallel()
		service := &costReportService{err: fmt.Errorf("report cost: %w", &usage.RunCostCapError{CapMicroUSD: 100})}

		w, _ := send(t, service, 1, report(`{"cost_microusd":101}`))

		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"code":"run_cost_cap_exceeded"`)
		assert.Contains(t, w.Body.String(), "at most 100 microusd")
	})

	t.Run("USE-061 a token of another run cannot report", func(t *testing.T) {
		t.Parallel()
		service := &costReportService{result: running}

		w, _ := send(t, service, 1, func(t *testing.T) *http.Request {
			t.Helper()
			return sdkRequestWithToken(t, http.MethodPost, "/v2/sdk/runs/run-1/cost", "run-1",
				generateRunToken(t, "run-2"), `{"cost_microusd":1}`)
		})

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
		assert.Empty(t, service.reports)
	})
}
