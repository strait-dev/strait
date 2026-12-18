package api

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

func TestNewImmediateTriggerRunBuildsRunEnvelope(t *testing.T) {
	t.Parallel()

	scheduledAt := time.Date(2026, 6, 4, 13, 0, 0, 0, time.UTC)
	expiresAt := scheduledAt.Add(5 * time.Minute)
	ctx := context.WithValue(context.Background(), ctxActorIDKey, "apikey:trigger")
	srv := &Server{config: &config.Config{}}
	state := &triggerRequestState{
		job: &domain.Job{
			ID:                 "job-1",
			ProjectID:          "project-1",
			Tags:               map[string]string{"team": "platform", "region": "default"},
			DefaultRunMetadata: map[string]string{"dependency_key": "default-dep", "retention": "short"},
			Version:            7,
			VersionID:          "version-7",
			ExecutionMode:      domain.ExecutionModeWorker,
			Queue:              "critical",
		},
		req: TriggerRequest{
			Tags:           map[string]string{"region": "eu"},
			Priority:       8,
			ConcurrencyKey: "customer-1",
		},
		payload:        json.RawMessage(`{"dependency_key":"payload-dep","ok":true}`),
		idempotencyKey: "idem-1",
	}
	input := &TriggerJobInput{
		Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
		Tracestate:  "vendor=value",
		SentryTrace: "0123456789abcdef0123456789abcdef-0123456789abcdef-1",
		Baggage:     "tenant=project-1",
	}

	state.req.ScheduledAt = &scheduledAt
	state.req.TTLSecs = new(300)
	ctx = store.ContextWithTrace(ctx, input.Traceparent, input.Tracestate)
	run, err := srv.newTriggerRun(newTriggerRunBase(ctx, input, triggerJobRoute, scheduledAt.Add(-time.Hour)), state)
	require.NoError(t, err)
	require.NotEmpty(t, run.ID)
	require.False(t, run.JobID !=
		"job-1" ||
		run.ProjectID !=
			"project-1")
	require.False(t, run.Status !=
		domain.RunStateScheduled ||
		run.Attempt != 1)
	require.Equal(t, domain.TriggerManual,
		run.
			TriggeredBy,
	)
	require.Equal(t, "apikey:trigger",
		run.CreatedBy,
	)
	require.False(t, run.Priority !=
		8 || run.
		ConcurrencyKey !=
		"customer-1" ||
		run.
			IdempotencyKey != "idem-1")
	require.False(t, run.JobVersion !=
		7 || run.
		JobVersionID !=
		"version-7")
	require.False(t, run.ExecutionMode !=
		domain.
			ExecutionModeWorker ||
		run.QueueName !=
			"critical")
	require.False(t, run.ScheduledAt ==
		nil ||
		!run.ScheduledAt.
			Equal(scheduledAt),
	)
	require.False(t, run.ExpiresAt ==
		nil ||
		!run.ExpiresAt.
			Equal(expiresAt))
	require.JSONEq(t, `{"dependency_key":"payload-dep","ok":true}`,

		string(run.Payload))
	require.False(t, run.Tags["team"] != "platform" ||

		run.Tags["region"] != "eu",
	)
	require.Equal(t, "payload-dep",
		run.Metadata["dependency_key"])
	require.Equal(t, "short", run.
		Metadata["retention"])
	require.Equal(t, triggerJobRoute,
		run.Metadata[domain.
			RunMetadataSentryRoute])
	require.Equal(t, input.Traceparent,
		run.Metadata[domain.
			RunMetadataTraceParent],
	)
	require.Equal(t, input.Baggage,
		run.Metadata[domain.
			RunMetadataSentryBaggage])
}

func TestNewTriggerRunMetadataIsIndependentAcrossRunsFromOneBase(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 9, 12, 0, 0, 0, time.UTC)
	ctx := context.WithValue(context.Background(), ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxRequestIDKey, "req-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:trigger")
	job := &domain.Job{
		ID:                 "job-1",
		ProjectID:          "project-1",
		Tags:               map[string]string{"team": "platform"},
		DefaultRunMetadata: map[string]string{"retention": "short"},
		TimeoutSecs:        30,
	}
	input := &TriggerJobInput{
		Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
		Tracestate:  "vendor=value",
		SentryTrace: "0123456789abcdef0123456789abcdef-0123456789abcdef-1",
		Baggage:     "tenant=project-1",
	}
	ctx = store.ContextWithTrace(ctx, input.Traceparent, input.Tracestate)
	base := newTriggerRunBase(ctx, input, bulkTriggerJobRoute, now)
	req := TriggerRequest{Tags: map[string]string{"tier": "gold"}}
	srv := &Server{config: &config.Config{}}

	first, err := srv.newTriggerRun(base, &triggerRequestState{
		job: job, req: req, payload: json.RawMessage(`{"dependency_key":"dep-1"}`),
	})
	require.NoError(t, err)
	second, err := srv.newTriggerRun(base, &triggerRequestState{
		job: job, req: req, payload: json.RawMessage(`{"dependency_key":"dep-2"}`),
	})
	require.NoError(t, err)

	for _, run := range []*domain.JobRun{first, second} {
		require.Equal(t, "short", run.Metadata["retention"])
		require.Equal(t, bulkTriggerJobRoute, run.Metadata[domain.RunMetadataSentryRoute])
		require.Equal(t, "api_key", run.Metadata[domain.RunMetadataSentryActorType])
		require.Equal(t, "req-1", run.Metadata[domain.RunMetadataSentryRequestID])
		require.Equal(t, input.Traceparent, run.Metadata[domain.RunMetadataTraceParent])
		require.Equal(t, input.Tracestate, run.Metadata[domain.RunMetadataTraceState])
		require.Equal(t, input.SentryTrace, run.Metadata[domain.RunMetadataSentryTrace])
		require.Equal(t, input.Baggage, run.Metadata[domain.RunMetadataSentryBaggage])
		require.Equal(t, map[string]string{"team": "platform", "tier": "gold"}, run.Tags)
	}
	require.Equal(t, "dep-1", first.Metadata[dependencyKeyMetadata])
	require.Equal(t, "dep-2", second.Metadata[dependencyKeyMetadata])

	first.Metadata["retention"] = "changed"
	first.Metadata[dependencyKeyMetadata] = "changed"
	first.Tags["team"], first.Tags["tier"] = "changed", "changed"
	assert.Equal(t, "short", second.Metadata["retention"])
	assert.Equal(t, "dep-2", second.Metadata[dependencyKeyMetadata])
	assert.Equal(t, map[string]string{"team": "platform", "tier": "gold"}, second.Tags)
	assert.Equal(t, "short", job.DefaultRunMetadata["retention"])
	assert.Equal(t, "platform", job.Tags["team"])
	assert.Equal(t, map[string]string{"tier": "gold"}, req.Tags)
}

func TestNewTriggerRunEmptyRequestMetadata(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 9, 12, 0, 0, 0, time.UTC)
	srv := &Server{config: &config.Config{}}
	job := &domain.Job{ID: "job-1", ProjectID: "project-1"}
	state := &triggerRequestState{job: job, payload: json.RawMessage(`{}`)}

	for name, tt := range map[string]struct {
		ctx  context.Context //nolint:containedctx // table case carries the request context to compare metadata
		want map[string]string
	}{
		"background request": {
			ctx: context.Background(),
			want: map[string]string{
				domain.RunMetadataSentryRoute: triggerJobRoute,
			},
		},
		"scoped request": {
			ctx: func() context.Context {
				ctx := context.WithValue(context.Background(), ctxActorTypeKey, "api_key")
				return context.WithValue(ctx, ctxRequestIDKey, "req-1")
			}(),
			want: map[string]string{
				domain.RunMetadataSentryActorType: "api_key",
				domain.RunMetadataSentryRequestID: "req-1",
				domain.RunMetadataSentryRoute:     triggerJobRoute,
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run, err := srv.newTriggerRun(newTriggerRunBase(tt.ctx, &TriggerJobInput{}, triggerJobRoute, now), state)
			require.NoError(t, err)
			require.Equal(t, tt.want, run.Metadata)
		})
	}
}

func TestExtractDependencyKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		payload json.RawMessage
		want    string
	}{
		{name: "empty", payload: nil, want: ""},
		{name: "empty object", payload: json.RawMessage(`{}`), want: ""},
		{name: "invalid", payload: json.RawMessage(`{`), want: ""},
		{name: "missing", payload: json.RawMessage(`{"ok":true}`), want: ""},
		{name: "token in value", payload: json.RawMessage(`{"message":"\"dependency_key\""}`), want: ""},
		{name: "nested key ignored", payload: json.RawMessage(`{"nested":{"dependency_key":"dep-nested"}}`), want: ""},
		{name: "non-string", payload: json.RawMessage(`{"dependency_key":42}`), want: ""},
		{name: "string", payload: json.RawMessage(`{"dependency_key":"dep-1"}`), want: "dep-1"},
		{name: "string with whitespace", payload: json.RawMessage(`{"dependency_key" : "dep-spaced"}`), want: "dep-spaced"},
		{name: "escaped string value", payload: json.RawMessage(`{"dependency_key":"dep-\u0031"}`), want: "dep-1"},
		{name: "escaped key", payload: json.RawMessage(`{"dependency\u005fkey":"dep-2"}`), want: "dep-2"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, extractDependencyKey(tt.
				payload))
		})
	}
}

func TestImmediateTriggerAuditDetailsOmitsEmptyOptionalFields(t *testing.T) {
	t.Parallel()

	details := immediateTriggerAuditDetails(&domain.JobRun{
		ID:          "run-1",
		Priority:    0,
		TriggeredBy: domain.TriggerManual,
	}, nil, "", false)

	require.Equal(t, "run-1", details["run_id"])
	require.Equal(t, domain.TriggerManual, details["triggered_by"])
	require.NotContains(t, details, "scheduled_at")
	require.NotContains(t, details, "idempotency_key_hash")
	require.NotContains(t, details, "tag_keys")
	require.NotContains(t, details, "waiting")
}

func TestImmediateTriggerAuditDetailsIncludesOperationalFields(t *testing.T) {
	t.Parallel()

	scheduledAt := time.Date(2026, 6, 9, 12, 0, 0, 0, time.UTC)
	details := immediateTriggerAuditDetails(&domain.JobRun{
		ID:          "run-1",
		Priority:    5,
		Tags:        map[string]string{"team": "platform", "env": "prod"},
		TriggeredBy: domain.TriggerManual,
	}, &scheduledAt, "idem-123", true)

	require.Equal(t, "run-1", details["run_id"])
	require.Equal(t, &scheduledAt, details["scheduled_at"])
	require.Equal(t, 5, details["priority"])
	require.Equal(t, "f6fdb32bfd0ba4734609b87192840b8609cea6025ab0f2452c950a1416102760", details["idempotency_key_hash"])
	require.Equal(t, []string{"env", "team"}, details["tag_keys"])
	require.Equal(t, true, details["waiting"])
}

// The audit entry of a trigger has one encoding, whether or not the run has
// tags.
func TestREST387_TheTriggerAuditEntryIsEncodedOneWay(t *testing.T) {
	t.Parallel()

	scheduledAt := time.Date(2026, 6, 9, 12, 0, 0, 0, time.UTC)
	run := &domain.JobRun{ID: "run-1", Priority: 5, TriggeredBy: domain.TriggerManual}
	const untagged = `{
		"run_id":"run-1",
		"priority":5,
		"triggered_by":"manual",
		"scheduled_at":"2026-06-09T12:00:00Z",
		"idempotency_key_hash":"f6fdb32bfd0ba4734609b87192840b8609cea6025ab0f2452c950a1416102760",
		"waiting":true
	}`

	for name, tt := range map[string]struct {
		tags map[string]string
		want string
	}{
		"without tags": {want: untagged},
		"with tags": {
			tags: map[string]string{"team": "platform"},
			want: strings.Replace(untagged, `"waiting":true`, `"waiting":true,"tag_keys":["team"]`, 1),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			written := make(chan json.RawMessage, 1)
			srv := newTestServer(t, &APIStoreMock{
				AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
					written <- ev.Details
					return nil
				}),
			}, &mockQueue{}, nil)
			ctx := context.WithValue(context.Background(), ctxActorIDKey, "user-1")
			ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
			tagged := *run
			tagged.Tags = tt.tags

			srv.emitImmediateTriggerAudit(ctx, &domain.Job{ID: "job-1", ProjectID: "proj-1"}, &tagged, &scheduledAt, "idem-123", true)

			select {
			case details := <-written:
				assert.JSONEq(t, tt.want, string(details))
			case <-time.After(5 * time.Second):
				require.Fail(t, "no audit entry was written")
			}
		})
	}
}

// A dependency key is a top-level string of an object payload. A payload that is
// no object has none, even when it carries the text of one.
func TestREST388_OnlyAnObjectPayloadCarriesADependencyKey(t *testing.T) {
	t.Parallel()

	for payload, want := range map[string]string{
		`"{\"dependency_key\":\"x\"}"`:        "",
		`"before {"`:                          "",
		`[{"dependency_key":"x"}]`:            "",
		`42`:                                  "",
		"  \n {\"dependency_key\":\"dep-1\"}": "dep-1",
		`{"dependency_key":"a","dependency_key":"b"}`:      "a",
		`{"dependency_key":null,"n":{"dependency_key":1}}`: "",
	} {
		assert.Equal(t, want, extractDependencyKey(json.RawMessage(payload)), payload)
	}
}

// The count of runs held for a dependency says nothing about which tenant or job
// they belong to.
func TestOBS070_TheDependencyWaitCountHasNoIDLabels(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	waits, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).
		Meter("dependency-waits").Int64Counter("strait_pipeline_dependency_waits_total")
	require.NoError(t, err)
	srv := newTestServer(t, &APIStoreMock{
		ListJobDependenciesFunc:         oneDependency,
		AreJobDependenciesSatisfiedFunc: func(context.Context, *domain.JobRun) (bool, error) { return false, nil },
	}, &mockQueue{}, nil)
	srv.jobDependencyCache = nil
	srv.metrics = &telemetry.Metrics{PipelineDependencyWaits: waits}

	held, err := srv.holdForDependencies(context.Background(), &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "proj-1"})
	require.NoError(t, err)
	require.True(t, held)

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	require.Len(t, collected.ScopeMetrics, 1)
	require.Len(t, collected.ScopeMetrics[0].Metrics, 1)
	sum, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1)
	assert.Equal(t, int64(1), sum.DataPoints[0].Value)
	assert.Zero(t, sum.DataPoints[0].Attributes.Len())
}

func TestHoldForDependenciesSkipsSatisfactionCheckWhenNoDependencies(t *testing.T) {
	t.Parallel()

	listCalls := 0
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		require.NoError(t, provider.Shutdown(context.Background()))
	})
	counter, err := provider.Meter("trigger-immediate-test").Int64Counter("strait_trigger_dependency_gate_total")
	require.NoError(t, err)

	ms := &APIStoreMock{
		ListJobDependenciesFunc: func(context.Context, string, int, *domain.PageCursor) ([]domain.JobDependency, error) {
			listCalls++
			return nil, nil
		},
		AreJobDependenciesSatisfiedFunc: func(context.Context, *domain.JobRun) (bool, error) {
			require.Fail(t, "dependency satisfaction query must be skipped for jobs with no dependency edges")
			return false, nil
		},
	}
	cache := newJobDependencyCache(time.Minute)
	t.Cleanup(cache.Stop)
	srv := &Server{
		store:              ms,
		jobDependencyCache: cache,
		metrics:            &telemetry.Metrics{TriggerDependencyGate: counter},
	}

	held, err := srv.holdForDependencies(context.Background(), &domain.JobRun{JobID: "job-1", ProjectID: "proj-1"})

	require.NoError(t, err)
	require.False(t, held)
	require.Equal(t, 1, listCalls)
	assertTriggerDependencyGateMetric(t, reader, "skipped")
}

func BenchmarkExtractDependencyKey(b *testing.B) {
	cases := []struct {
		name    string
		payload json.RawMessage
	}{
		{name: "missing", payload: json.RawMessage(`{"ok":true,"value":123}`)},
		{name: "empty_object", payload: json.RawMessage(`{}`)},
		{name: "present", payload: json.RawMessage(`{"dependency_key":"dep-1","ok":true}`)},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = extractDependencyKey(tc.payload)
			}
		})
	}
}

func assertTriggerDependencyGateMetric(t *testing.T, reader *sdkmetric.ManualReader, result string) {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "strait_trigger_dependency_gate_total" {
				continue
			}
			sum, ok := metric.Data.(metricdata.Sum[int64])
			require.Truef(t, ok, "unexpected metric type %T", metric.Data)
			for _, point := range sum.DataPoints {
				if point.Value != 1 {
					continue
				}
				got, ok := point.Attributes.Value("result")
				if ok && got.AsString() == result {
					return
				}
			}
		}
	}
	require.Failf(t, "test failure", "metric result=%q not found in %#v", result, rm.ScopeMetrics)
}
