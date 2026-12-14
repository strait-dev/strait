package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/leonardomso/tick"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/queue"
	"strait/internal/telemetry"
)

// exitFunc is called when a scheduler component has spent its panic budget.
// Defaults to os.Exit(1). Tests override this to verify the crash path without
// actually killing the process.
var exitFunc = func(code int) { os.Exit(code) }

var captureSchedulerCheckIn = sentry.CaptureCheckIn

// componentKey labels a log line, breadcrumb or metric with the scheduler
// component it is about.
const componentKey = "component"

// restartPolicy decides what a panic in a scheduler component costs.
type restartPolicy struct {
	// initialBackoff is the wait before the first restart. It doubles with each
	// further panic inside window, up to maxBackoff.
	initialBackoff time.Duration
	maxBackoff     time.Duration
	// maxPanics panics of one component inside window end the process.
	maxPanics int
	window    time.Duration
}

var componentRestartPolicy = restartPolicy{
	initialBackoff: time.Second,
	maxBackoff:     30 * time.Second,
	maxPanics:      5,
	window:         5 * time.Minute,
}

type schedulerCheckInContextKey struct{}

type schedulerCheckInContext struct {
	meta      sentrySchedulerMetadata
	component string
}

type sentrySchedulerMetadata struct {
	mode                 string
	region               string
	version              string
	checkInsEnabled      bool
	checkInMonitorPrefix string
}

// superviseComponent runs fn and survives its panics. It returns when the component has ended
// for good: fn returned, ctx is over, or no restart is left.
//
// A panic is logged with its stack, reported to Sentry and counted, and the
// component starts again after a doubling backoff. Every scheduler component is
// a loop over state that lives in PostgreSQL, so a panic in one pass leaves
// nothing in memory that the next start needs, and taking the node down would
// stop the API and the workers on it for a fault in a background pass. A
// component that panics componentRestartPolicy.maxPanics times inside the
// window is not passing through a bad row: its state or the code is broken, so
// the process exits and the process manager replaces it. A shutdown during the
// backoff ends the component without a restart.
func superviseComponent(ctx context.Context, meta sentrySchedulerMetadata, name string, fn func(context.Context)) {
	policy := componentRestartPolicy
	var panics []time.Time
	for {
		if !runComponentAttempt(ctx, meta, name, fn) {
			return
		}

		panics = panicsWithin(panics, time.Now(), policy.window)

		if len(panics) >= policy.maxPanics {
			slog.Error("scheduler component keeps panicking, crashing process",
				componentKey, name, "panics", len(panics), "window", policy.window)
			recordComponentPanic(ctx, name, "crash_loop_exit")
			exitFunc(1)
			return
		}
		if ctx.Err() != nil {
			return
		}

		backoff := restartBackoff(policy.initialBackoff, policy.maxBackoff, len(panics))
		slog.Warn("scheduler component restarting after panic",
			componentKey, name, "backoff", backoff, "panics_in_window", len(panics))
		recordComponentPanic(ctx, name, "restarted")
		if !waitToRestart(ctx, backoff) {
			return
		}
	}
}

// panicsWithin adds a panic at now to the earlier ones still inside the window.
func panicsWithin(panics []time.Time, now time.Time, window time.Duration) []time.Time {
	kept := panics[:0]
	for _, at := range panics {
		if now.Sub(at) < window {
			kept = append(kept, at)
		}
	}
	return append(kept, now)
}

// restartBackoff doubles initial for each earlier panic, up to limit.
func restartBackoff(initial, limit time.Duration, panics int) time.Duration {
	backoff := initial << (panics - 1)
	if backoff <= 0 || backoff > limit {
		return limit
	}
	return backoff
}

// waitToRestart waits out the backoff and reports false if ctx ended first.
func waitToRestart(ctx context.Context, backoff time.Duration) bool {
	timer := time.NewTimer(backoff)
	select {
	case <-ctx.Done():
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

// runComponentAttempt runs fn once and reports whether it panicked.
func runComponentAttempt(parent context.Context, meta sentrySchedulerMetadata, name string, fn func(context.Context)) (panicked bool) {
	ctx := context.WithValue(telemetry.EnsureSentryHub(parent), schedulerCheckInContextKey{}, schedulerCheckInContext{
		meta:      meta,
		component: name,
	})
	checkInID := startSchedulerLifecycleCheckIn(meta, name)
	checkInStart := time.Now()
	checkInFinished := false
	defer func() {
		if !checkInFinished {
			finishSchedulerLifecycleCheckIn(meta, name, checkInID, sentry.CheckInStatusOK, time.Since(checkInStart))
		}
	}()
	telemetry.AddSentryBreadcrumb(ctx, "scheduler.component", "scheduler component started", map[string]any{
		componentKey: name,
	})
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		panicked = true
		checkInFinished = true
		finishSchedulerLifecycleCheckIn(meta, name, checkInID, sentry.CheckInStatusError, time.Since(checkInStart))
		telemetry.AddSentryBreadcrumb(ctx, "scheduler.component", "scheduler component panic", map[string]any{
			componentKey: name,
			"panic":      fmt.Sprintf("%v", r),
		})
		slog.Error("scheduler component panicked",
			componentKey, name,
			"panic", fmt.Sprintf("%v", r),
			"stack", string(debug.Stack()),
		)

		if hub := sentry.GetHubFromContext(ctx); hub != nil {
			hub.WithScope(func(scope *sentry.Scope) {
				applySchedulerSentryScope(scope, meta, name, r)
				hub.Recover(r)
			})
			sentry.Flush(2 * time.Second)
		}
	}()
	fn(ctx)
	checkInFinished = true
	finishSchedulerLifecycleCheckIn(meta, name, checkInID, sentry.CheckInStatusOK, time.Since(checkInStart))
	return false
}

// recordComponentPanic counts a component panic by what the supervisor did.
func recordComponentPanic(ctx context.Context, component, outcome string) {
	qm, err := queue.Metrics()
	if err != nil || qm == nil || qm.SchedulerComponentPanics == nil {
		return
	}
	qm.SchedulerComponentPanics.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(
		attribute.String(componentKey, component),
		attribute.String("outcome", outcome),
	))
}

func startSchedulerLifecycleCheckIn(meta sentrySchedulerMetadata, component string) sentry.EventID {
	if !meta.checkInsEnabled {
		return ""
	}
	eventID := captureSchedulerCheckIn(&sentry.CheckIn{
		MonitorSlug: schedulerCheckInSlug(meta, component),
		Status:      sentry.CheckInStatusInProgress,
	}, nil)
	if eventID == nil {
		return ""
	}
	return *eventID
}

func finishSchedulerLifecycleCheckIn(
	meta sentrySchedulerMetadata,
	component string,
	checkInID sentry.EventID,
	status sentry.CheckInStatus,
	duration time.Duration,
) {
	if !meta.checkInsEnabled {
		return
	}
	captureSchedulerCheckIn(&sentry.CheckIn{
		ID:          checkInID,
		MonitorSlug: schedulerCheckInSlug(meta, component),
		Status:      status,
		Duration:    duration,
	}, nil)
}

func runSchedulerCycleCheckIn(ctx context.Context, interval time.Duration, fn func()) {
	_ = runSchedulerCycleCheckInWithError(ctx, interval, func() error {
		fn()
		return nil
	})
}

func runSchedulerCycleCheckInWithError(ctx context.Context, interval time.Duration, fn func() error) (err error) {
	checkInCtx, ok := ctx.Value(schedulerCheckInContextKey{}).(schedulerCheckInContext)
	if !ok || !checkInCtx.meta.checkInsEnabled {
		return fn()
	}
	component := checkInCtx.component + "_cycle"
	checkInID := startSchedulerCycleCheckIn(checkInCtx.meta, component, interval)
	started := time.Now()
	status := sentry.CheckInStatusOK
	defer func() {
		if r := recover(); r != nil {
			status = sentry.CheckInStatusError
			finishSchedulerCycleCheckIn(checkInCtx.meta, component, checkInID, status, time.Since(started), nil)
			panic(r)
		}
		if err != nil {
			status = sentry.CheckInStatusError
		}
		finishSchedulerCycleCheckIn(checkInCtx.meta, component, checkInID, status, time.Since(started), nil)
	}()
	return fn()
}

func startSchedulerCycleCheckIn(meta sentrySchedulerMetadata, component string, interval time.Duration) sentry.EventID {
	eventID := captureSchedulerCheckIn(&sentry.CheckIn{
		MonitorSlug: schedulerCheckInSlug(meta, component),
		Status:      sentry.CheckInStatusInProgress,
	}, schedulerMonitorConfig(interval))
	if eventID == nil {
		return ""
	}
	return *eventID
}

func finishSchedulerCycleCheckIn(
	meta sentrySchedulerMetadata,
	component string,
	checkInID sentry.EventID,
	status sentry.CheckInStatus,
	duration time.Duration,
	monitorConfig *sentry.MonitorConfig,
) {
	captureSchedulerCheckIn(&sentry.CheckIn{
		ID:          checkInID,
		MonitorSlug: schedulerCheckInSlug(meta, component),
		Status:      status,
		Duration:    duration,
	}, monitorConfig)
}

func schedulerMonitorConfig(interval time.Duration) *sentry.MonitorConfig {
	if interval <= 0 {
		return nil
	}
	// Rounded up, so a positive interval is at least one minute.
	minutes := int64(interval / time.Minute)
	if interval%time.Minute != 0 {
		minutes++
	}
	return &sentry.MonitorConfig{
		Schedule:      sentry.IntervalSchedule(minutes, sentry.MonitorScheduleUnitMinute),
		CheckInMargin: minutes,
		MaxRuntime:    minutes,
	}
}

func schedulerCheckInSlug(meta sentrySchedulerMetadata, component string) string {
	prefix := sanitizeSchedulerCheckInPart(meta.checkInMonitorPrefix)
	if prefix == "" {
		prefix = "strait-scheduler"
	}
	name := sanitizeSchedulerCheckInPart(component)
	if name == "" {
		name = "component"
	}
	return prefix + "-" + name
}

func sanitizeSchedulerCheckInPart(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	var b strings.Builder
	lastDash := false
	for _, r := range value {
		ok := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if ok {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

func applySchedulerSentryScope(scope *sentry.Scope, meta sentrySchedulerMetadata, name string, panicValue any) {
	telemetry.ApplySentryRuntimeScope(scope, telemetry.SentryRuntime{
		Subsystem: telemetry.SubsystemScheduler,
		Mode:      meta.mode,
		Region:    meta.region,
		Version:   meta.version,
	})
	telemetry.SetSentryTag(scope, telemetry.TagOperation, name)
	scope.SetContext("scheduler.component", sentry.Context{
		componentKey: name,
		"panic":      fmt.Sprintf("%v", panicValue),
	})
}

// componentTracker owns the running components. Its zero value is ready to use.
type componentTracker struct {
	mu     sync.Mutex
	scope  *tick.Scope // nil until the first component
	sentry sentrySchedulerMetadata
}

// track launches fn with panic recovery and restarts. The component ends with the context of the
// first call, or at stop. Between a panic and the restart it is still running for stop.
func (t *componentTracker) track(ctx context.Context, name string, fn func(context.Context)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.scope == nil {
		t.scope = tick.Open(ctx, tick.NoLimit)
	}
	meta := t.sentry
	t.scope.Go(name, func(ctx context.Context) (tick.None, error) {
		// A failed task would cancel the other components. The supervisor already settles every
		// panic of fn, so what escapes it ends this component only.
		telemetry.RunRecovered(name, func() { superviseComponent(ctx, meta, name, fn) })
		return tick.None{}, nil
	})
}

// stop cancels the components and waits until every one has ended or timeout has passed. It logs
// each one that still runs at the deadline at Error, counts it on
// strait.scheduler.shutdown_timeouts_total, and returns how many there were. Those run on.
func (t *componentTracker) stop(parent context.Context, timeout time.Duration) int {
	t.mu.Lock()
	scope := t.scope
	t.mu.Unlock()
	if scope == nil {
		return 0
	}
	if timeout <= 0 {
		timeout = defaultComponentShutdownTimeout
	}

	scope.Cancel()
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	err := scope.Drain(ctx)
	unfinished, ok := errors.AsType[*tick.UnfinishedError](err)
	if !ok {
		// A component that the end of the context kept from starting is a normal stop.
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("scheduler components did not stop cleanly", "error", err)
		}
		return 0
	}

	var qm *queue.QueueMetrics
	if m, err := queue.Metrics(); err == nil {
		qm = m
	}
	for _, name := range unfinished.Running {
		slog.Error("scheduler component exceeded shutdown deadline",
			componentKey, name,
			"timeout", timeout,
		)
		if qm != nil && qm.SchedulerShutdownTimeouts != nil {
			// parent, not ctx: ctx is already over, and an exporter may drop
			// what is recorded on a cancelled context.
			qm.SchedulerShutdownTimeouts.Add(parent, 1, metric.WithAttributes(
				attribute.String(componentKey, name),
			))
		}
	}
	return len(unfinished.Running)
}

const defaultComponentShutdownTimeout = 15 * time.Second
