package worker

import (
	"context"
	"net/http"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.yaml.in/yaml/v4"

	"strait/internal/domain"
	"strait/internal/testutil/telemetrytest"
)

// failureSelector returns the metric and the outcomes that the alert on failed dispatches counts, as the rule file
// has them.
func failureSelector(t *testing.T) (metric string, outcomes *regexp.Regexp) {
	t.Helper()
	raw, err := os.ReadFile("../../monitoring/prometheus-rules.yaml")
	require.NoError(t, err)
	var doc struct {
		Groups []struct {
			Rules []struct {
				Alert string `yaml:"alert"`
				Expr  string `yaml:"expr"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	for _, group := range doc.Groups {
		for _, rule := range group.Rules {
			if rule.Alert == "StraitWorkerDispatchErrorRateHigh" {
				found := regexp.MustCompile(`rate\((\w+)_count\{outcome=~"([^"]+)"\}`).FindStringSubmatch(rule.Expr)
				require.Len(t, found, 3, rule.Expr)
				return found[1], regexp.MustCompile("^(?:" + found[2] + ")$")
			}
		}
	}
	require.Fail(t, "the alert is gone")
	return "", nil
}

// StraitWorkerDispatchErrorRateHigh once counted only runs on a worker, so it was silent while every HTTP run failed.
//
//nolint:paralleltest // replaces the instruments of the package
func TestHTTPDispatchMovesTheMetricOfItsAlert(t *testing.T) {
	metric, failure := failureSelector(t)
	answer := func(status int) roundTripFunc {
		return func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
		}
	}
	fallbackAnswers := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "fallback.test" {
			return answer(http.StatusOK)(req)
		}
		return answer(http.StatusTooManyRequests)(req)
	})
	canceled := func(_ context.Context, ids []string) ([]string, error) { return ids, nil }

	for _, tt := range []struct {
		name         string
		transport    roundTripFunc
		fallback     string
		listCanceled func(context.Context, []string) ([]string, error)
		noSigningKey bool
		want         string // the outcome, empty when nothing is recorded
	}{
		{name: "OBS-024 an endpoint that answers", transport: answer(http.StatusOK), want: "success"},
		{name: "OBS-024 an endpoint that fails", transport: answer(http.StatusInternalServerError), want: "error"},
		{name: "OBS-024 an endpoint that does not answer in time", transport: func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}, want: "timeout"},
		{name: "OBS-024 a fallback that answers", transport: fallbackAnswers, fallback: "http://fallback.test", want: "success"},
		{name: "OBS-024 a fallback that fails too is one attempt", transport: answer(http.StatusBadGateway), fallback: "http://fallback.test", want: "error"},
		{name: "OBS-024 a call that cannot be built", transport: answer(http.StatusOK), noSigningKey: true, want: "error"},
		{name: "OBS-024 a run canceled before its call is no failure", transport: answer(http.StatusOK), listCanceled: canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			recorder := telemetrytest.Install(t)
			previous, fresh := workerMetrics.Load(), newWorkerMetrics()
			workerMetrics.Store(&fresh)
			t.Cleanup(func() { workerMetrics.Store(previous) })

			store := &mockExecutorStore{listCanceledFn: tt.listCanceled, getJobFn: func(context.Context, string) (*domain.Job, error) {
				job := testJob("http://primary.test", 1, 1)
				job.FallbackEndpointURL = tt.fallback
				return job, nil
			}}
			exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, &http.Client{Transport: tt.transport})
			if tt.noSigningKey {
				exec.jwtSigningKey = ""
			}
			exec.execute(t.Context(), testRun(1))

			recorded, ok := recorder.Metric(metric)
			if tt.want == "" {
				assert.False(t, ok, "a canceled run neither worked nor failed")
				return
			}
			require.True(t, ok, "%s has no point", metric)
			histogram, ok := recorded.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			require.Len(t, histogram.DataPoints, 1)
			point := histogram.DataPoints[0]
			assert.EqualValues(t, 1, point.Count)
			labels := map[string]string{}
			for _, label := range point.Attributes.ToSlice() {
				labels[string(label.Key)] = label.Value.AsString()
			}
			assert.Equal(t, map[string]string{"mode": "http", "outcome": tt.want}, labels, "no label names a project or a run")
			assert.Equal(t, tt.want != "success", failure.MatchString(labels["outcome"]), "what the alert counts as failed")
		})
	}
}
