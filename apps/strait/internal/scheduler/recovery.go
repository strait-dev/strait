package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/sourcegraph/conc"

	"strait/internal/queue"
	"strait/internal/telemetry"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// exitFunc is called when a scheduler component has spent its panic budget.
// Defaults to os.Exit(1). Tests override this to verify the crash path without
// actually killing the process.
var exitFunc = func(code int) { os.Exit(code) }

var captureSchedulerCheckIn = sentry.CaptureCheckIn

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

// safeGo wraps a goroutine with panic recovery and the restart policy of
// safeGoWithContext.
func safeGo(wg *conc.WaitGroup, name string, fn func()) {
	safeGoWithContext(context.Background(), sentrySchedulerMetadata{}, wg, name, func(context.Context) {
		fn()
	})
}

type sentrySchedulerMetadata struct {
	mode                 string
	region               string
	version              string
	checkInsEnabled      bool
	checkInMonitorPrefix string
}

// safeGoWithContext runs fn in the wait group and survives its panics.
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
func safeGoWithContext(ctx context.Context, meta sentrySchedulerMetadata, wg *conc.WaitGroup, name string, fn func(context.Context)) {
	wg.Go(func() {
		policy := componentRestartPolicy
		var panics []time.Time
		for {
			if !runComponentAttempt(ctx, meta, name, fn) {
				return
			}

			now := time.Now()
			kept := panics[:0]
			for _, at := range panics {
				if now.Sub(at) < policy.window {
					kept = append(kept, at)
				}
			}
			panics = append(kept, now)

			if len(panics) >= policy.maxPanics {
				slog.Error("scheduler component keeps panicking, crashing process",
					"component", name, "panics", len(panics), "window", policy.window)
				recordComponentPanic(ctx, name, "crash_loop_exit")
				exitFunc(1)
				return
			}
			if ctx.Err() != nil {
				return
			}

			backoff := policy.initialBackoff << (len(panics) - 1)
			if backoff <= 0 || backoff > policy.maxBackoff {
				backoff = policy.maxBackoff
			}
			slog.Warn("scheduler component restarting after panic",
				"component", name, "backoff", backoff, "panics_in_window", len(panics))
			recordComponentPanic(ctx, name, "restarted")
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	})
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
		"component": name,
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
			"component": name,
			"panic":     fmt.Sprintf("%v", r),
		})
		slog.Error("scheduler component panicked",
			"component", name,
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
		attribute.String("component", component),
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
	minutes := int64(interval / time.Minute)
	if interval%time.Minute != 0 {
		minutes++
	}
	if minutes < 1 {
		minutes = 1
	}
	return &sentry.MonitorConfig{
		Schedule:      sentry.IntervalSchedule(minutes, sentry.MonitorScheduleUnitMinute),
		CheckInMargin: maxInt64(1, minutes),
		MaxRuntime:    maxInt64(1, minutes),
	}
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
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
		"component": name,
		"panic":     fmt.Sprintf("%v", panicValue),
	})
}

// componentTracker records per-component done channels so Stop can wait on
// each one with an individual deadline.
type componentTracker struct {
	mu     sync.Mutex
	items  []componentHandle
	sentry sentrySchedulerMetadata
}

type componentHandle struct {
	name string
	done chan struct{}
}

// track launches fn with panic recovery (via safeGo) and registers a
// per-component done channel so Stop can enforce a shutdown deadline.
func (t *componentTracker) track(ctx context.Context, wg *conc.WaitGroup, name string, fn func(context.Context)) {
	done := make(chan struct{})
	t.mu.Lock()
	t.items = append(t.items, componentHandle{name: name, done: done})
	t.mu.Unlock()
	safeGoWithContext(ctx, t.sentry, wg, name, func(componentCtx context.Context) {
		defer close(done)
		fn(componentCtx)
	})
}

// waitWithTimeout blocks until every tracked component finishes or the
// single shared deadline elapses. Components still running past the
// deadline are logged at Error and counted on
// strait.scheduler.shutdown_timeouts_total. Returns the number of
// components that timed out.
//
// Waits run concurrently under one deadline: if N components each can
// take up to `timeout` to drain, total wall-clock is ~timeout, not
// N*timeout. This keeps scheduler shutdown within the configured shutdown
// deadline even when several components are slow to unwind.
//
// Uses context.WithTimeout rather than a shared time.After channel
// because a time.After value can only be consumed once: if any watcher
// goroutine drains it first, the outer select can no longer observe
// the deadline and blocks forever on finished. A Done() channel,
// being close-based, is safely broadcast to every receiver.
func (t *componentTracker) waitWithTimeout(parent context.Context, timeout time.Duration) int {
	t.mu.Lock()
	handles := make([]componentHandle, len(t.items))
	copy(handles, t.items)
	t.mu.Unlock()

	if timeout <= 0 {
		timeout = defaultComponentShutdownTimeout()
	}
	if len(handles) == 0 {
		return 0
	}

	var qm *queue.QueueMetrics
	if m, err := queue.Metrics(); err == nil {
		qm = m
	}

	ctx, cancel := context.WithTimeout(parent, timeout)
	var waiterWG conc.WaitGroup
	defer waiterWG.Wait()
	defer cancel()

	finished := make(chan int, len(handles))
	for i, h := range handles {
		waiterWG.Go(func() {
			select {
			case <-h.done:
				finished <- i
			case <-ctx.Done():
				return
			}
		})
	}

	done := make(map[int]struct{}, len(handles))
	for len(done) < len(handles) {
		select {
		case idx := <-finished:
			done[idx] = struct{}{}
		case <-ctx.Done():
			// Deadline hit: log everything still unfinished and count.
			timedOut := 0
			for i, h := range handles {
				if _, ok := done[i]; ok {
					continue
				}
				timedOut++
				slog.Error("scheduler component exceeded shutdown deadline",
					"component", h.name,
					"timeout", timeout,
				)
				if qm != nil && qm.SchedulerShutdownTimeouts != nil {
					// Use parent rather than ctx because ctx is already
					// cancelled by the timeout; the metric SDK may still
					// propagate the attributes but downstream exporters
					// often honour ctx.Err() and drop cancelled records.
					qm.SchedulerShutdownTimeouts.Add(parent, 1, metric.WithAttributes(
						attribute.String("component", h.name),
					))
				}
			}
			return timedOut
		}
	}
	return 0
}

func defaultComponentShutdownTimeout() time.Duration {
	return 15 * time.Second
}
