package scheduler

import (
	"time"

	"github.com/robfig/cron/v3"

	"strait/internal/domain"
)

// trigDSTMaxSearch bounds how many wall-clock candidates one Next call
// inspects. Each candidate is strictly later than the previous one, and only
// the second pass through a repeated interval maps candidates to instants at or
// before the reference time. Candidates are whole minutes and no zone repeats
// more than a few hours, so this covers a schedule that matches every minute.
const trigDSTMaxSearch = 256

// trigDSTParser parses standard cron expressions and wraps schedules whose hour
// field is fixed so that daylight-saving transitions follow one stated rule:
//
//   - A wall-clock time that does not exist (spring forward) fires once, at the
//     first valid minute after the gap.
//   - A wall-clock time that occurs twice (fall back) fires once, at its first
//     occurrence.
//
// Schedules whose hour field matches every hour (for example "0 * * * *" or
// "*/15 * * * *") keep the plain instant-based cadence, so an hourly schedule
// produces every UTC hour exactly once across a transition.
//
// An "@every" schedule fires on a fixed grid, so every process and every
// reload computes the same fire times.
type trigDSTParser struct {
	inner cron.Parser
}

func newTrigDSTParser() trigDSTParser {
	return trigDSTParser{
		inner: cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor),
	}
}

// Parse implements cron.ScheduleParser.
func (p trigDSTParser) Parse(spec string) (cron.Schedule, error) {
	schedule, err := domain.ParseCron(p.inner, spec)
	if err != nil {
		return nil, err
	}
	if every, ok := schedule.(cron.ConstantDelaySchedule); ok {
		minimum := time.Duration(domain.DefaultMinScheduleIntervalSecs) * time.Second
		return trigEverySchedule{period: max(every.Delay, minimum)}, nil
	}
	specSchedule, ok := schedule.(*cron.SpecSchedule)
	if !ok || specSchedule.Location == time.UTC || trigHourFieldMatchesAll(specSchedule) {
		return schedule, nil
	}
	return trigDSTSchedule{spec: specSchedule}, nil
}

// trigEverySchedule is an "@every" schedule anchored to the clock instead of to
// the moment it was registered.
type trigEverySchedule struct {
	period time.Duration
}

// Next implements cron.Schedule.
func (s trigEverySchedule) Next(t time.Time) time.Time {
	return t.Truncate(s.period).Add(s.period)
}

// trigHourFieldMatchesAll reports whether every hour of the day matches. The
// star bit is ignored: "*" and "0-23" behave the same.
func trigHourFieldMatchesAll(s *cron.SpecSchedule) bool {
	const hoursPerDay = 24
	const allHours = (1 << hoursPerDay) - 1
	return s.Hour&allHours == allHours
}

type trigDSTSchedule struct {
	spec *cron.SpecSchedule
}

// Next implements cron.Schedule. It evaluates the expression against wall-clock
// fields in UTC, then maps each matching wall-clock time to the real instant in
// the schedule's zone.
func (s trigDSTSchedule) Next(t time.Time) time.Time {
	loc := s.spec.Location
	if loc == time.Local {
		loc = t.Location()
	}
	local := t.In(loc)
	wall := time.Date(local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), local.Second(), local.Nanosecond(), time.UTC)

	wallSpec := *s.spec
	wallSpec.Location = time.UTC

	for range trigDSTMaxSearch {
		wall = wallSpec.Next(wall)
		if wall.IsZero() {
			return time.Time{}
		}
		instant := trigWallToInstant(wall, loc)
		if instant.After(t) {
			return instant
		}
	}
	return time.Time{}
}

// trigWallToInstant maps wall-clock fields (carried in a UTC time) to an
// instant in loc. A nonexistent wall-clock time maps to the first instant after
// the gap; an ambiguous one maps to its first occurrence.
func trigWallToInstant(wall time.Time, loc *time.Location) time.Time {
	year, month, day := wall.Date()
	hour, minute, second := wall.Clock()
	candidate := time.Date(year, month, day, hour, minute, second, 0, loc)

	cYear, cMonth, cDay := candidate.Date()
	cHour, cMinute, cSecond := candidate.Clock()
	if cYear != year || cMonth != month || cDay != day || cHour != hour || cMinute != minute || cSecond != second {
		return trigGapEnd(candidate)
	}
	return trigFirstOccurrence(candidate)
}

// trigGapEnd returns the transition instant that ends the gap candidate fell
// into. candidate sits within one gap length of that transition, while the
// opposite bound of its zone period is months away.
func trigGapEnd(candidate time.Time) time.Time {
	start, end := candidate.ZoneBounds()
	switch {
	case start.IsZero() && end.IsZero():
		return candidate
	case start.IsZero():
		return end
	case end.IsZero():
		return start
	case candidate.Sub(start) <= end.Sub(candidate):
		return start
	default:
		return end
	}
}

// trigFirstOccurrence returns the earliest instant that shows the same
// wall-clock time as candidate. It differs from candidate only when candidate
// lies in the repeated interval after a fall-back transition.
func trigFirstOccurrence(candidate time.Time) time.Time {
	start, _ := candidate.ZoneBounds()
	if start.IsZero() {
		return candidate
	}
	_, offset := candidate.Zone()
	_, previousOffset := start.Add(-time.Second).Zone()
	if previousOffset <= offset {
		return candidate
	}
	earlier := candidate.Add(-time.Duration(previousOffset-offset) * time.Second)
	if earlier.Before(start) {
		return earlier
	}
	return candidate
}
