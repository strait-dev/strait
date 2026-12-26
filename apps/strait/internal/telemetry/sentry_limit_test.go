package telemetry_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"strait/internal/telemetry"
	"strait/internal/testutil/tasks"
)

// send passes an event through the options of a client, as the SDK does.
func send(opts sentry.ClientOptions, event *sentry.Event, err error) *sentry.Event {
	return opts.BeforeSend(event, &sentry.EventHint{OriginalException: err})
}

func sentOf(opts sentry.ClientOptions, events int, event func(i int) (*sentry.Event, error)) int {
	sent := 0
	for i := range events {
		e, err := event(i)
		if send(opts, e, err) != nil {
			sent++
		}
	}
	return sent
}

func stackAt(line int) *sentry.Stacktrace {
	return &sentry.Stacktrace{Frames: []sentry.Frame{
		{Module: "strait/internal/worker", Function: "run", Lineno: line},
		{Module: "strait/internal/telemetry", Function: "(*SentryHandler).Handle", Lineno: 1},
		{Module: "github.com/getsentry/sentry-go", Function: "NewStacktrace", Lineno: 1},
	}}
}

func TestOBS040_SentryLimitPerGroup(t *testing.T) {
	t.Parallel()

	t.Run("OBS-040 a burst of 500 events of one group sends 60 and another group still gets through", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			opts := telemetry.SentryClientOptions(telemetry.SentryConfig{}, 0)
			deadlock := func(int) (*sentry.Event, error) {
				return &sentry.Event{}, &pgconn.PgError{Code: "40P01", TableName: "job_runs"}
			}
			assert.Equal(t, 60, sentOf(opts, 500, deadlock))
			other := send(opts, &sentry.Event{}, &pgconn.PgError{Code: "23505", TableName: "jobs"})
			assert.NotNil(t, other)
		})
	})

	t.Run("OBS-040 no minute holds more than 60, wherever it starts", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			opts := telemetry.SentryClientOptions(telemetry.SentryConfig{}, 0)
			var sent []time.Time
			// Ten events a second for five minutes.
			for range 3000 {
				if send(opts, &sentry.Event{Message: "boom"}, nil) != nil {
					sent = append(sent, time.Now())
				}
				time.Sleep(100 * time.Millisecond)
			}
			require.Len(t, sent, 300)
			for i := 60; i < len(sent); i++ {
				require.GreaterOrEqual(t, sent[i].Sub(sent[i-60]), time.Minute)
			}
		})
	})

	t.Run("OBS-040 messages with ids from one line are one group, and another line is another", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			opts := telemetry.SentryClientOptions(telemetry.SentryConfig{}, 0)
			at := func(line int) func(int) (*sentry.Event, error) {
				return func(i int) (*sentry.Event, error) {
					return &sentry.Event{
						Message: fmt.Sprintf("run %d failed", i),
						Threads: []sentry.Thread{{Stacktrace: stackAt(line)}},
					}, nil
				}
			}
			assert.Equal(t, 60, sentOf(opts, 500, at(10)))
			assert.Equal(t, 60, sentOf(opts, 500, at(20)))
		})
	})

	t.Run("OBS-040 a flood of groups has a bound, and it ends with the flood", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			opts := telemetry.SentryClientOptions(telemetry.SentryConfig{}, 0)
			distinct := func(i int) (*sentry.Event, error) {
				return &sentry.Event{Fingerprint: []string{"group", strconv.Itoa(i)}}, nil
			}
			assert.Equal(t, 256+60, sentOf(opts, 5000, distinct))
			time.Sleep(time.Minute)
			assert.Equal(t, 60, sentOf(opts, 100, func(int) (*sentry.Event, error) {
				return &sentry.Event{Fingerprint: []string{"new"}}, nil
			}))
		})
	})

	t.Run("OBS-040 an expected error takes no place", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			opts := telemetry.SentryClientOptions(telemetry.SentryConfig{}, 0)
			assert.Zero(t, sentOf(opts, 500, func(int) (*sentry.Event, error) {
				return &sentry.Event{Message: "same"}, telemetry.MarkExpectedNotFound(errors.New("no row"))
			}))
			assert.Equal(t, 60, sentOf(opts, 500, func(int) (*sentry.Event, error) {
				return &sentry.Event{Message: "same"}, errors.New("no row")
			}))
		})
	})

	t.Run("OBS-040 goroutines that report together share the limit", func(t *testing.T) {
		t.Parallel()
		opts := telemetry.SentryClientOptions(telemetry.SentryConfig{}, 0)
		const reporters = 8
		sent := make([]int, reporters)
		group := tasks.New(t)
		for i := range reporters {
			group.Go(func() {
				sent[i] = sentOf(opts, 100, func(int) (*sentry.Event, error) {
					return &sentry.Event{Message: "boom"}, nil
				})
			})
		}
		group.Wait()
		total := 0
		for _, n := range sent {
			total += n
		}
		assert.Equal(t, 60, total)
	})
}

// The whole path: an error log, the SDK, the limit and the count of what it dropped.
//
//nolint:paralleltest // It replaces the meter provider of the process.
func TestOBS040_DroppedEventsAreCounted(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	ctx, events := sentryLog(t, telemetry.SentryConfig{})
	logger := errorLogger()
	for i := range 500 {
		logger.ErrorContext(ctx, fmt.Sprintf("run %d failed", i))
	}

	assert.Len(t, events(), 60)
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	dropped := int64(0)
	for _, scope := range collected.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if sum, ok := instrument.Data.(metricdata.Sum[int64]); ok && instrument.Name == "strait_sentry_events_dropped_total" {
				require.Len(t, sum.DataPoints, 1)
				assert.Zero(t, sum.DataPoints[0].Attributes.Len(), "a group is unbounded, so it is no label")
				dropped = sum.DataPoints[0].Value
			}
		}
	}
	assert.EqualValues(t, 440, dropped)
}

func TestOBS036_RequiredTagsOnEveryEvent(t *testing.T) {
	t.Parallel()
	process := telemetry.SentryConfig{Mode: "Engine", Region: "IAD", Release: "v2.0.0+abc"}

	for name, tc := range map[string]struct {
		tags map[string]string
		err  error
		want map[string]string
	}{
		"OBS-036 an event without tags gets those of the process": {
			want: map[string]string{"subsystem": "unknown", "mode": "engine", "region": "iad", "version": "v2.0.0+abc"},
		},
		"OBS-036 the tags of the capture site win, and unknown ones do not": {
			tags: map[string]string{"subsystem": "webhook", "mode": "unknown", "region": "fra", "version": "unknown"},
			want: map[string]string{"subsystem": "webhook", "mode": "engine", "region": "fra", "version": "v2.0.0+abc"},
		},
		"OBS-036 a subsystem that is not in the list is unknown": {
			tags: map[string]string{"subsystem": "billing"},
			want: map[string]string{"subsystem": "unknown", "mode": "engine", "region": "iad", "version": "v2.0.0+abc"},
		},
		"OBS-036 an error with a status sets the status class": {
			err: fmt.Errorf("serve: %w", statusErr(503)),
			want: map[string]string{
				"subsystem": "unknown", "mode": "engine", "region": "iad", "version": "v2.0.0+abc",
				"status_class": "5xx", "error_type": "telemetry_test.statusErr",
			},
		},
		"OBS-036 a status code tag sets the status class": {
			tags: map[string]string{"status_code": "502"},
			want: map[string]string{
				"subsystem": "unknown", "mode": "engine", "region": "iad", "version": "v2.0.0+abc",
				"status_code": "502", "status_class": "5xx",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := send(telemetry.SentryClientOptions(process, 0), &sentry.Event{Tags: tc.tags}, tc.err)
			require.NotNil(t, got)
			assert.Equal(t, tc.want, got.Tags)
		})
	}

	t.Run("OBS-036 an error log takes the project and environment of its span", func(t *testing.T) {
		t.Parallel()
		ctx, events := sentryLog(t, process)
		ctx, span := sdktrace.NewTracerProvider().Tracer("test").Start(ctx, "work")
		defer span.End()
		telemetry.SetSpanTenant(ctx, "proj-span", "env-span")
		logger := errorLogger()

		logger.ErrorContext(ctx, "from the span")
		logger.ErrorContext(ctx, "named by the log", "project_id", "proj-log")

		got := events()
		require.Len(t, got, 2)
		assert.Equal(t, "proj-span", got[0].Tags["project_id"])
		assert.Equal(t, "env-span", got[0].Tags["environment_id"])
		assert.Equal(t, "v2.0.0+abc", got[0].Release)
		assert.Equal(t, "proj-log", got[1].Tags["project_id"])
	})
}

type statusErr int

func (e statusErr) Error() string  { return "status" }
func (e statusErr) GetStatus() int { return int(e) }

func errorLogger() *slog.Logger {
	//nolint:sloglint // slog.DiscardHandler is off at every level, so the Sentry handler would see no record.
	return slog.New(telemetry.NewSentryHandler(slog.NewTextHandler(io.Discard, nil)))
}

// sentryLog returns a context whose hub sends to memory, and the events it sent.
func sentryLog(t *testing.T, cfg telemetry.SentryConfig) (ctx context.Context, sent func() []*sentry.Event) {
	t.Helper()
	opts := telemetry.SentryClientOptions(cfg, 0)
	transport := &sentry.MockTransport{}
	opts.Transport = transport
	client, err := sentry.NewClient(opts)
	require.NoError(t, err)
	return sentry.SetHubOnContext(t.Context(), sentry.NewHub(client, sentry.NewScope())), transport.Events
}
