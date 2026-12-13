package telemetry

import (
	"errors"
	"reflect"
	"testing"

	"github.com/getsentry/sentry-go"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
)

func TestBuildSentryRelease_OBS037(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		version string
		commit  string
		want    string
	}{
		{name: "version only", version: "v1.2.3", commit: "none", want: "v1.2.3"},
		{name: "version and short commit", version: "v1.2.3", commit: "abc123", want: "v1.2.3+abc123"},
		{name: "version and long commit", version: "v1.2.3", commit: "abcdef1234567890", want: "v1.2.3+abcdef123456"},
		{name: "default version", version: "", commit: "", want: "dev"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.
				want, BuildSentryRelease(tc.version, tc.commit))
		})
	}
}

func TestApplySentryFingerprint_Rules(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		event *sentry.Event
		err   error
		want  []string
	}{
		{
			name:  "pg error uses code and table",
			event: &sentry.Event{},
			err: &pgconn.PgError{
				Code:      "23505",
				TableName: "job_runs",
				Message:   `duplicate key value violates unique constraint "job_runs_pkey"`,
			},
			want: []string{"db", "23505", "job_runs"},
		},
		{
			name: "grpc uses service rpc and code",
			event: &sentry.Event{Tags: map[string]string{
				"service": "strait.worker.v1.WorkerService",
				"rpc":     "StreamTasks",
			}},
			err:  status.Error(codes.Unavailable, "worker unavailable"),
			want: []string{"grpc", "strait.worker.v1.WorkerService", "StreamTasks", "Unavailable"},
		},
		{
			name: "workflow uses step breadcrumb and failure reason",
			event: &sentry.Event{
				Tags: map[string]string{
					"subsystem":      "workflow",
					"failure_reason": "job_error",
				},
				Breadcrumbs: []*sentry.Breadcrumb{{
					Category: "workflow.step",
					Data: map[string]any{
						"step_type": "job",
					},
				}},
			},
			err:  errors.New("step failed"),
			want: []string{"workflow", "job", "job_error"},
		},
		{
			name:  "domain transition error",
			event: &sentry.Event{},
			err:   &domain.InvalidTransitionError{From: "queued", To: "completed"},
			want:  []string{"domain.transition", "queued", "completed"},
		},
		{
			name:  "endpoint error uses status class",
			event: &sentry.Event{},
			err:   &domain.EndpointError{StatusCode: 503},
			want:  []string{"endpoint", "5xx"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := BeforeSend(tc.event, &sentry.EventHint{OriginalException: tc.err})
			require.NotNil(t,
				got)

			require.True(t, reflect.
				DeepEqual(got.Fingerprint,

					tc.want))
		})
	}
}

func TestApplySentryFingerprint_PreservesExplicitFingerprint(t *testing.T) {
	t.Parallel()

	event := &sentry.Event{Fingerprint: []string{"custom", "fingerprint"}}
	got := BeforeSend(event, &sentry.EventHint{
		OriginalException: &pgconn.PgError{Code: "23505", TableName: "job_runs"},
	})
	require.NotNil(t,
		got)

	require.True(t, reflect.
		DeepEqual(got.Fingerprint,

			[]string{"custom", "fingerprint"}))
}

func TestSentryClientOptionsCarriesRelease(t *testing.T) {
	t.Parallel()

	opts := SentryClientOptions(SentryConfig{
		DSN:         "https://public@example.com/1",
		Environment: "test",
		Release:     "v1.2.3+abc123",
	}, 0)
	require.Equal(t, "v1.2.3+abc123",

		opts.Release,
	)
}

func TestSentryClientOptionsEnablesTracingWithSampler(t *testing.T) {
	t.Parallel()

	opts := SentryClientOptions(SentryConfig{
		DSN:                     "https://public@example.com/1",
		MaxBreadcrumbs:          64,
		MaxSpans:                256,
		MaxErrorDepth:           16,
		StrictTraceContinuation: true,
	}, 0.25)
	require.True(t, opts.
		EnableTracing,
	)
	require.NotNil(t,
		opts.TracesSampler,
	)

	require.InDelta(t, 0,
		opts.TracesSampleRate, 1e-9,
	)
	require.False(t, opts.
		MaxBreadcrumbs !=
		64 ||
		opts.MaxSpans != 256 || opts.
		MaxErrorDepth != 16)
	require.True(t, opts.
		StrictTraceContinuation,
	)
}
