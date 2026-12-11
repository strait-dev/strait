package usage

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/redis/go-redis/v9"
)

// dayThresholdMemory outlives a daily budget period, so a threshold is told once.
const dayThresholdMemory = 36 * time.Hour

// thresholdPercents enumerates the boundaries we notify on as a project's
// spend approaches its budget. Order matters: Emit
// only emits the highest crossed bucket so an org racing past 80 → 100 in a
// single call records the most actionable signal, not three of them.
//
// Declared as an array (not a slice) so callers cannot mutate it at runtime.
// The constructor below also rejects any future edit that breaks the
// strictly-ascending order the highest-crossed scan depends on.
var thresholdPercents = mustAscendingThresholdPercents([...]int{80, 90, 100})

func mustAscendingThresholdPercents(percents [3]int) [3]int {
	for i := 1; i < len(percents); i++ {
		if percents[i] <= percents[i-1] {
			panic(fmt.Sprintf(
				"usage: threshold percents must be strictly ascending; got %v",
				percents,
			))
		}
	}
	if percents[0] <= 0 {
		panic(fmt.Sprintf(
			"usage: threshold percents must start above 0; got %v",
			percents,
		))
	}
	return percents
}

// usageThresholdKey is the Redis SETNX key that dedupes a (scope, metric,
// percent, period) emission. The period component gates the window, daily
// metrics use the calendar day in UTC, monthly metrics use the calendar
// month, so a fresh window starts from zero with no manual reset.
func usageThresholdKey(scopeID, metricName string, pct int, period string) string {
	return fmt.Sprintf("strait:usage_threshold:%s:%s:%d:%s", scopeID, metricName, pct, period)
}

// usageThresholdMonthlyTTL keeps a monthly-window dedupe entry alive long
// enough to outlast any single budget month. 62 days covers monthly windows
// even when a budget period straddles a 31-day month with a few hours of
// clock skew on either side.
func usageThresholdMonthlyTTL() time.Duration {
	return 62 * 24 * time.Hour
}

// usageThresholdDailyTTL keeps a daily-window dedupe entry alive 36 hours.
// The period component (e.g. "2026-05-10") rotates at UTC midnight so the
// next day starts from a different key regardless of TTL, but a 36h window
// covers worst-case clock skew between the writer and a follow-up reader on
// the previous day's key. Sticking the previous monthly TTL on a daily key
// would leave 90% of the keyspace as garbage that Redis must eventually
// evict, costing memory for nothing.
func usageThresholdDailyTTL() time.Duration {
	return dayThresholdMemory
}

// dailyPeriodLen is len("YYYY-MM-DD"). Monthly periods use len("YYYY-MM")
// (7 chars). The period string is the only signal we have at the dedupe
// site; treat any length other than the daily one as monthly so an unknown
// future cadence defaults to the longer, safer TTL.
func dailyPeriodLen() int {
	return len("2006-01-02")
}

// usageThresholdTTLFor selects the dedupe TTL based on the period string
// shape. Centralising the choice here means a future cadence (hourly,
// weekly) lands in one place instead of being scattered through the emit
// path.
func usageThresholdTTLFor(period string) time.Duration {
	if len(period) == dailyPeriodLen() {
		return usageThresholdDailyTTL()
	}
	return usageThresholdMonthlyTTL()
}

// ThresholdEvent describes one 80, 90, or 100 percent crossing.
type ThresholdEvent struct {
	ProjectID string
	Metric    string
	Period    string
	Percent   int
	Current   int64
	Limit     int64
}

// ThresholdSink delivers one crossing. A non-nil error means the crossing was
// not delivered: the notifier forgets it so the next check reports it again.
type ThresholdSink func(context.Context, ThresholdEvent) error

// ThresholdNotifier reports the first time a counter crosses 80, 90, or 100
// percent of its limit in a period. A Redis SETNX dedupes each (project,
// metric, percent, period) so concurrent callers and repeated checks report a
// crossing once; when the sink fails, the claim is released and the crossing is
// reported again on the next check. Without Redis it reports nothing: the
// reports are advisory.
type ThresholdNotifier struct {
	rdb    redis.Cmdable
	sink   ThresholdSink
	logger *slog.Logger
}

// NewThresholdNotifier returns a notifier that calls sink for each new
// crossing. rdb may be nil, which disables reporting.
func NewThresholdNotifier(rdb redis.Cmdable, sink ThresholdSink, logger *slog.Logger) *ThresholdNotifier {
	if logger == nil {
		logger = slog.Default()
	}
	return &ThresholdNotifier{rdb: rdb, sink: sink, logger: logger}
}

// Emit records a one-shot 80/90/100% notification for a metered counter. It
// is safe to call from the hot path of every check: the SETNX dedupe holds
// under concurrent callers, and the duplicate path costs one Redis round-trip.
//
// metric is the short tag (for example "project_budget"). period is the
// calendar key that scopes the dedupe: "2026-05" for monthly counters and
// "2026-05-10" for daily counters.
//
// Crossings are evaluated against the current value, and only the highest
// crossed bucket is reported so a counter racing past 80 to 100 produces the
// most actionable signal, not three. Limits of zero or below are no-ops.
//
//nolint:cyclop,gocyclo,maintidx // claim, deliver and release of one notification, in order
func (n *ThresholdNotifier) Emit(ctx context.Context, projectID, metric, period string, current, limit int64) {
	if n == nil || projectID == "" || metric == "" || period == "" {
		return
	}
	if limit <= 0 {
		return
	}

	highest := -1
	for _, pct := range thresholdPercents {
		if percentReached(current, limit, pct) {
			highest = pct
		}
	}
	if highest < 0 {
		return
	}

	if n.rdb == nil {
		return
	}

	key := usageThresholdKey(projectID, metric, highest, period)
	set, err := n.rdb.SetNX(ctx, key, "1", usageThresholdTTLFor(period)).Result()
	if err != nil {
		// A failed dedupe means we cannot tell whether this crossing was
		// already reported. Log at error level so operators can alert on it.
		n.logger.Error("usage threshold dedupe failed",
			"project_id", projectID,
			"metric", metric,
			"threshold_pct", highest,
			"error", err,
		)
		return
	}
	if !set {
		return
	}

	n.logger.Info("usage threshold reached",
		"project_id", projectID,
		"metric", metric,
		"threshold_pct", highest,
		"current", current,
		"limit", limit,
	)
	if n.sink == nil {
		return
	}
	err = n.sink(ctx, ThresholdEvent{
		ProjectID: projectID,
		Metric:    metric,
		Period:    period,
		Percent:   highest,
		Current:   current,
		Limit:     limit,
	})
	if err == nil {
		return
	}
	// Release the claim so the next check delivers this crossing again. Use a
	// context that outlives a canceled request, or the release is lost with it.
	n.logger.Error("usage threshold delivery failed; will retry on the next check",
		"project_id", projectID,
		"metric", metric,
		"threshold_pct", highest,
		"error", err,
	)
	if delErr := n.rdb.Del(context.WithoutCancel(ctx), key).Err(); delErr != nil {
		n.logger.Error("usage threshold claim release failed; this crossing will not be retried",
			"project_id", projectID,
			"metric", metric,
			"threshold_pct", highest,
			"error", delErr,
		)
	}
}

// percentReached reports whether current is at or above pct% of limit. We
// avoid floating point by cross-multiplying: current/limit >= pct/100 iff
// current*100 >= limit*pct. Both sides fit comfortably in int64 for any
// realistic usage counter, but we still saturate on overflow so a buggy
// caller passing math.MaxInt64 cannot wrap into negative space and return
// the wrong answer.
func percentReached(current, limit int64, pct int) bool {
	if limit <= 0 || current < 0 || pct <= 0 {
		return false
	}
	// current * 100 overflows int64 when current > MaxInt64/100. Anything
	// past that threshold is, by definition, far beyond any plan cap, so
	// saturate to true (definitely reached).
	if current > math.MaxInt64/100 {
		return true
	}
	// limit * pct overflows int64 when limit > MaxInt64/pct. The crossing
	// is mathematically valid but unreachable in int64, saturate to
	// false (impossible to reach an effectively-infinite threshold).
	if limit > math.MaxInt64/int64(pct) {
		return false
	}
	return current*100 >= limit*int64(pct)
}
