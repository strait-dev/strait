package telemetry

import (
	"context"
	"log/slog"

	"github.com/leonardomso/tick"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// The kinds of failure that TaskHook counts.
const (
	taskPanicked = "panic"
	taskLost     = "lost_error"
	taskStuck    = "stuck"
)

// TaskHook reports what goes wrong in a background task and reaches no caller: a panic, an
// error that nobody read, and a task that ignores its cancel. It logs each one, so it also
// reaches Sentry, and counts it. Put it on the context of the process with tick.WithHook,
// after InitMetrics. A call that has its own context takes the hook with it.
func TaskHook() (*tick.Hook, error) {
	failures, err := otel.Meter("strait").Int64Counter(
		"strait_background_task_failures_total",
		metric.WithDescription("Background tasks that panicked, lost an error or ignored their cancel"),
		metric.WithUnit("1"),
	)
	if err != nil {
		return nil, err
	}
	count := func(ctx context.Context, kind string) {
		failures.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
	}
	return &tick.Hook{
		Panicked: func(ctx context.Context, err *tick.PanicError) {
			count(ctx, taskPanicked)
			slog.ErrorContext(ctx, "background task panicked", "task", err.Task, "panic", err.Value, "stack", string(err.Stack))
		},
		Lost: func(ctx context.Context, task tick.TaskInfo, err error) {
			count(ctx, taskLost)
			slog.ErrorContext(ctx, "background task failed and nothing read its error", "task", task.Name, "error", err)
		},
		Stuck: func(ctx context.Context, task tick.TaskInfo) {
			count(ctx, taskStuck)
			slog.WarnContext(ctx, "background task still runs after its cancel", "task", task.Name)
		},
	}, nil
}
