package usage

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// PeriodStatus is where a project stands against one meter limit.
type PeriodStatus struct {
	Period    Period
	Key       LimitKey
	Limit     int64
	Used      int64
	Remaining int64
	ResetAt   time.Time
}

// Status returns the project's standing against every limit on meter, one entry per
// period that has a limit. A project with no limit on the meter returns none. Counts come
// from the count cache when it has them and from Postgres otherwise. A store failure
// returns *DegradedError.
func (s *Service) Status(ctx context.Context, projectID string, meter Meter) ([]PeriodStatus, error) {
	if !meter.Valid() {
		return nil, fmt.Errorf("usage: unknown meter %q", string(meter))
	}
	now := s.now()
	var out []PeriodStatus
	for _, pl := range s.periodLimits(projectID, meter, now) {
		used, err := s.used(ctx, projectID, meter, pl.window)
		if err != nil {
			return nil, degraded("read usage", err)
		}
		out = append(out, PeriodStatus{
			Period:    pl.window.Period,
			Key:       pl.key,
			Limit:     pl.limit,
			Used:      used,
			Remaining: max(pl.limit-used, 0),
			ResetAt:   pl.window.End,
		})
	}
	return out, nil
}

func (s *Service) used(ctx context.Context, projectID string, meter Meter, w Window) (int64, error) {
	load := func(ctx context.Context) (int64, error) {
		return s.store.Used(ctx, s.db, projectID, meter, w.Start, w.End)
	}
	if s.counts == nil {
		return load(ctx)
	}
	return s.counts.Used(ctx, projectID, meter, w, load)
}

// Tightest returns the status with the fewest remaining units, which is the one the usage
// headers show (REST-114). The second result is false when there is no limit.
func Tightest(statuses []PeriodStatus) (PeriodStatus, bool) {
	if len(statuses) == 0 {
		return PeriodStatus{}, false
	}
	best := statuses[0]
	for _, st := range statuses[1:] {
		if st.Remaining < best.Remaining {
			best = st
		}
	}
	return best, true
}

// Check is a cheap pre-check: would one more unit of meter be allowed right now? It reads
// the count cache, so it may be a moment stale. It returns *OverLimitError when a limit is
// used up and nil otherwise. It does not record anything and does not decide admission:
// Admit repeats the check under a lock. In enforce mode a store failure returns
// *DegradedError; in warn mode it is allowed; in disabled mode Check returns nil.
func (s *Service) Check(ctx context.Context, projectID string, meter Meter) error {
	if s.mode == ModeDisabled {
		return nil
	}
	statuses, err := s.Status(ctx, projectID, meter)
	if err != nil {
		if s.mode == ModeWarn {
			s.logger.Warn("usage check failed, allowing in warn mode", "error", err)
			return nil
		}
		return err
	}
	var breach *OverLimitError
	for _, st := range statuses {
		if st.Remaining < 1 {
			breach = &OverLimitError{
				ProjectID: projectID, Kind: string(st.Key), Meter: meter,
				Limit: st.Limit, Used: st.Used, ResetAt: st.ResetAt,
			}
		}
	}
	if breach == nil {
		return nil
	}
	if s.mode == ModeWarn {
		s.warn(breach)
		return nil
	}
	return breach
}

// MeterTotal is one meter's total over a report window.
type MeterTotal struct {
	Meter  Meter
	Unit   string
	Amount int64
}

// Report is a project's meters over a window of UTC days.
type Report struct {
	ProjectID string
	// From is the first day and To is the day after the last, both UTC midnight.
	From time.Time
	To   time.Time
	// Totals has one entry per meter in Meters order, zero when nothing was recorded.
	Totals []MeterTotal
	// Daily is the committed total of each day and meter in the window, oldest first. It
	// includes what leases have not flushed into usage_daily yet.
	Daily []DailyAmount
}

// Report returns the project's per-meter totals and daily rows for the days in [from, to).
// Only the named project's rows are read. An empty window returns zero totals. A store
// failure returns *DegradedError.
func (s *Service) Report(ctx context.Context, projectID string, from, to time.Time) (*Report, error) {
	if projectID == "" {
		return nil, errors.New("usage: project id is required")
	}
	from, to = Day(from), Day(to)
	if to.Before(from) {
		return nil, fmt.Errorf("usage: report end %s is before start %s", to.Format(time.DateOnly), from.Format(time.DateOnly))
	}
	daily, err := s.store.Daily(ctx, s.db, projectID, from, to)
	if err != nil {
		return nil, degraded("read usage", err)
	}
	sums := make(map[Meter]int64, len(Meters()))
	for _, row := range daily {
		sums[row.Meter] += row.Amount
	}
	totals := make([]MeterTotal, 0, len(Meters()))
	for _, m := range Meters() {
		totals = append(totals, MeterTotal{Meter: m, Unit: m.Unit(), Amount: sums[m]})
	}
	return &Report{ProjectID: projectID, From: from, To: to, Totals: totals, Daily: daily}, nil
}

// Reconcile rebuilds the cached day and month counts of every limited meter for the
// projects from Postgres. Run it on a timer to repair drift between the count cache and
// usage_daily (USE-Q12). It does nothing without a count cache.
func (s *Service) Reconcile(ctx context.Context, projectIDs []string) error {
	if s.counts == nil {
		return nil
	}
	now := s.now()
	var errs []error
	for _, projectID := range projectIDs {
		for _, meter := range Meters() {
			for _, pl := range s.periodLimits(projectID, meter, now) {
				used, err := s.store.Used(ctx, s.db, projectID, meter, pl.window.Start, pl.window.End)
				if err != nil {
					errs = append(errs, degraded("reconcile "+string(meter), err))
					continue
				}
				if err := s.counts.Set(ctx, projectID, meter, pl.window, used); err != nil {
					errs = append(errs, err)
				}
			}
		}
	}
	return errors.Join(errs...)
}

// Concurrency returns the project's cap on runs executing at once. The second result is
// false when the project has no cap.
func (s *Service) Concurrency(projectID string) (int, bool) {
	v, ok := s.limits.Lookup(projectID, LimitConcurrency)
	return clampInt(v), ok
}

// RetentionKind picks which retention window to read.
type RetentionKind string

const (
	// RetentionRuns is how long finished runs are kept.
	RetentionRuns RetentionKind = "runs"
	// RetentionRecord is how long the Record is kept.
	RetentionRecord RetentionKind = "record"
)

// RetentionDays returns the project's configured retention in days. The second result is
// false when none is configured, and the caller then keeps its own default. The value
// comes from config only, so a store failure can never shorten retention (USE-045).
func (s *Service) RetentionDays(projectID string, kind RetentionKind) (int, bool) {
	key := LimitRunRetentionDays
	if kind == RetentionRecord {
		key = LimitRecordRetentionDays
	}
	v, ok := s.limits.Lookup(projectID, key)
	return clampInt(v), ok
}

// RateLimit is the REST request limit that applies to one caller.
type RateLimit struct {
	// Limited is false when nothing limits the caller: no throttling (REST-107).
	Limited bool
	// PerMinute is the request cap when Limited is true.
	PerMinute int64
}

// RESTRateLimit resolves the REST rate limit for a project. The project's value (or the
// instance default) applies first. A key limit above zero may lower it but never raise it
// (REST-108). With no project or default value, a key limit still applies to its own key,
// and with neither there is no throttling (REST-107). Disabled mode never limits.
func (s *Service) RESTRateLimit(projectID string, keyPerMinute int64) RateLimit {
	if s.mode == ModeDisabled {
		return RateLimit{}
	}
	project, hasProject := s.limits.Lookup(projectID, LimitRESTRequestsPerMinute)
	switch {
	case hasProject && keyPerMinute > 0:
		return RateLimit{Limited: true, PerMinute: min(project, keyPerMinute)}
	case hasProject:
		return RateLimit{Limited: true, PerMinute: project}
	case keyPerMinute > 0:
		return RateLimit{Limited: true, PerMinute: keyPerMinute}
	default:
		return RateLimit{}
	}
}

func clampInt(v int64) int {
	const maxInt = int(^uint(0) >> 1)
	if v > int64(maxInt) {
		return maxInt
	}
	return int(v)
}
