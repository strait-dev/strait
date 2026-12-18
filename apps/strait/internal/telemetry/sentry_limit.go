package telemetry

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

const (
	// sentryGroupLimit is how many events of one group a process sends in any
	// sentryGroupWindow. The events of a burst past this number say nothing the
	// first ones did not.
	sentryGroupLimit  = 60
	sentryGroupWindow = time.Minute
	// maxSentryGroups bounds the memory of the limiter. While this many groups sent
	// something in the last window, the events of every new group share one limit.
	maxSentryGroups = 256
	// maxSentryGroupBytes bounds a group name that is made of message text.
	maxSentryGroupBytes = 256

	moduleFramePrefix    = "strait/"
	mainFrameModule      = "main"
	telemetryFrameModule = "strait/internal/telemetry"
)

// sentryLimiter drops the error events of a group that already sent its share.
// It decides from memory under a short lock and never waits, because it runs in the
// goroutine that reports the error, which is often serving a request.
type sentryLimiter struct {
	dropped metric.Int64Counter

	mu     sync.Mutex
	groups map[string]*sentryGroup
	// rest is the limit that new groups share while groups is full.
	rest sentryGroup
}

// sentryGroup holds when a group sent its last events. next is the oldest of them.
type sentryGroup struct {
	sent [sentryGroupLimit]time.Time
	next int
}

func newSentryLimiter() *sentryLimiter {
	// Sentry starts before the metrics. An instrument of the global meter records
	// nothing until InitMetrics installs the provider, and is usable from the start.
	dropped, _ := otel.Meter("strait").Int64Counter(
		"strait_sentry_events_dropped_total",
		metric.WithDescription("Error events not sent to Sentry because their group reached its limit for the minute"),
	)
	return &sentryLimiter{dropped: dropped, groups: make(map[string]*sentryGroup)}
}

// allow reports whether event may be sent, and counts it when it may not.
func (l *sentryLimiter) allow(event *sentry.Event) bool {
	if l.take(sentryEventGroup(event)) {
		return true
	}
	if l.dropped != nil {
		l.dropped.Add(context.Background(), 1)
	}
	return false
}

func (l *sentryLimiter) take(name string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	return l.group(name, now).take(now)
}

func (l *sentryLimiter) group(name string, now time.Time) *sentryGroup {
	if group, ok := l.groups[name]; ok {
		return group
	}
	if len(l.groups) >= maxSentryGroups {
		for old, group := range l.groups {
			if group.idle(now) {
				delete(l.groups, old)
			}
		}
	}
	if len(l.groups) >= maxSentryGroups {
		return &l.rest
	}
	group := &sentryGroup{}
	l.groups[name] = group
	return group
}

func (g *sentryGroup) take(now time.Time) bool {
	// An unused slot holds the zero time, which is older than any window.
	if now.Sub(g.sent[g.next]) < sentryGroupWindow {
		return false
	}
	g.sent[g.next] = now
	g.next = (g.next + 1) % sentryGroupLimit
	return true
}

func (g *sentryGroup) idle(now time.Time) bool {
	latest := g.sent[(g.next+sentryGroupLimit-1)%sentryGroupLimit]
	return now.Sub(latest) >= sentryGroupWindow
}

// sentryEventGroup names the group of an event: its fingerprint, else the type of its
// error and the line that reported it. A message often holds an id or the text of a
// customer error, so it names the group only when no line of ours is known.
func sentryEventGroup(event *sentry.Event) string {
	if len(event.Fingerprint) > 0 {
		return shortGroupName(strings.Join(event.Fingerprint, "\x00"))
	}
	origin := sentryEventOrigin(event)
	if origin == "" {
		origin = event.Message
		if len(event.Exception) > 0 {
			origin = event.Exception[len(event.Exception)-1].Value
		}
	}
	return shortGroupName(event.Tags[SentryTagErrorType] + "\x00" + origin)
}

// shortGroupName cuts a long name, as a copy so the limiter does not keep the whole text.
func shortGroupName(name string) string {
	if len(name) <= maxSentryGroupBytes {
		return name
	}
	return strings.Clone(name[:maxSentryGroupBytes])
}

// sentryEventOrigin returns the innermost line of Strait on the stack of the event,
// without this package: its log handler and its recover are on the stack of every event
// they report. It is empty when the stack holds no such line.
func sentryEventOrigin(event *sentry.Event) string {
	stack := sentryEventStack(event)
	if stack == nil {
		return ""
	}
	for i := len(stack.Frames) - 1; i >= 0; i-- {
		frame := &stack.Frames[i]
		if frame.Module == telemetryFrameModule {
			continue
		}
		if frame.Module == mainFrameModule || strings.HasPrefix(frame.Module, moduleFramePrefix) {
			return frame.Module + "." + frame.Function + ":" + strconv.Itoa(frame.Lineno)
		}
	}
	return ""
}

func sentryEventStack(event *sentry.Event) *sentry.Stacktrace {
	for _, exception := range slices.Backward(event.Exception) {
		if exception.Stacktrace != nil {
			return exception.Stacktrace
		}
	}
	for i := range event.Threads {
		if stack := event.Threads[i].Stacktrace; stack != nil {
			return stack
		}
	}
	return nil
}
