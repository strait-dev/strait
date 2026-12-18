package domain

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// DefaultMinScheduleIntervalSecs is the default value of
// min_schedule_interval_secs, the smallest gap a schedule may leave between two
// of its fire times.
const DefaultMinScheduleIntervalSecs = 60

var (
	// ErrScheduleTooFrequent reports a schedule whose fire times can be closer
	// than the minimum interval.
	ErrScheduleTooFrequent = errors.New("schedule fires more often than the minimum interval")

	// ErrWindowNeverOpens reports an execution window that matches no minute.
	ErrWindowNeverOpens = errors.New("execution window never opens")
)

// scheduleScanStart opens a four year scan, long enough to see every
// combination of month length, leap day, and weekday that a cron expression can
// select.
var scheduleScanStart = time.Date(2028, time.January, 1, 0, 0, 0, 0, time.UTC)

const scheduleScanYears = 4

// ParseCron is parser.Parse for text a tenant wrote. The cron library panics on a
// time zone prefix that no space follows, such as "TZ=UTC", which is an error
// here. Every expression is parsed through it.
func ParseCron(parser cron.ScheduleParser, expr string) (cron.Schedule, error) {
	if namesZone(expr) && !strings.Contains(expr, " ") {
		return nil, errors.New("cron time zone has no schedule after it")
	}
	return parser.Parse(expr)
}

func namesZone(expr string) bool {
	return strings.HasPrefix(expr, "TZ=") || strings.HasPrefix(expr, "CRON_TZ=")
}

var (
	// ErrCronTimezone reports a cron time zone that does not exist.
	ErrCronTimezone = errors.New("invalid cron_timezone")
	// ErrCronExpression reports a cron expression that cannot be scheduled.
	ErrCronExpression = errors.New("invalid cron expression")
)

// CheckCron reports whether the scheduler can fire expr read in timezone. An
// expression that names its own zone takes no timezone beside it: the two would
// leave a schedule that never fires. "Local" is the zone of the server and is refused.
func CheckCron(expr, timezone string) error {
	if timezone != "" {
		if err := CheckTimezone(timezone); err != nil {
			return ErrCronTimezone
		}
		if namesZone(expr) {
			return ErrCronExpression
		}
	}
	if _, err := ParseCron(StandardCronParser(), expr); err != nil {
		return ErrCronExpression
	}
	return nil
}

// StandardCronParser reads what cron.ParseStandard reads: five fields or a
// descriptor such as "@hourly".
func StandardCronParser() cron.Parser {
	return cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
}

// CheckScheduleInterval returns ErrScheduleTooFrequent when two fire times of
// the cron expression can be closer than minimum. Fire times are compared on
// the wall clock, so a daylight-saving change does not alter the answer.
func CheckScheduleInterval(expr string, minimum time.Duration) error {
	schedule, err := ParseCron(StandardCronParser(), expr)
	if err != nil {
		return fmt.Errorf("parse cron expression: %w", err)
	}

	var interval time.Duration
	switch s := schedule.(type) {
	case cron.ConstantDelaySchedule:
		interval = s.Delay
	case *cron.SpecSchedule:
		// Five fields cannot express anything below one minute.
		if minimum <= time.Minute {
			return nil
		}
		interval = shortestScheduleGap(s)
	default:
		return fmt.Errorf("parse cron expression: unsupported schedule type %T", schedule)
	}

	if interval > 0 && interval < minimum {
		return fmt.Errorf("%w: every %s, minimum %s", ErrScheduleTooFrequent, interval, minimum)
	}
	return nil
}

const (
	minutesPerHour = 60
	minutesPerDay  = 24 * minutesPerHour
	oneDay         = 24 * time.Hour
)

// shortestScheduleGap returns the shortest wall-clock distance between two fire
// times, or zero when the expression never fires twice.
func shortestScheduleGap(spec *cron.SpecSchedule) time.Duration {
	first, last, shortest := -1, -1, 0
	for minute := range minutesPerDay {
		if spec.Hour&(1<<(minute/minutesPerHour)) == 0 || spec.Minute&(1<<(minute%minutesPerHour)) == 0 {
			continue
		}
		if first < 0 {
			first = minute
		} else if gap := minute - last; shortest == 0 || gap < shortest {
			shortest = gap
		}
		last = minute
	}
	if first < 0 {
		return 0
	}

	if days := closestScheduleDays(spec); days > 0 {
		if gap := days*minutesPerDay - last + first; shortest == 0 || gap < shortest {
			shortest = gap
		}
	}
	return time.Duration(shortest) * time.Minute
}

// closestScheduleDays returns the smallest number of days between two dates the
// expression selects, or zero when it selects fewer than two.
func closestScheduleDays(spec *cron.SpecSchedule) int {
	wall := *spec
	wall.Location = time.UTC

	end := scheduleScanStart.AddDate(scheduleScanYears, 0, 0)
	var previous time.Time
	closest := 0
	for cursor := scheduleScanStart.Add(-time.Second); ; {
		next := wall.Next(cursor)
		if next.IsZero() || !next.Before(end) {
			return closest
		}
		day := next.Truncate(oneDay)
		if !previous.IsZero() {
			if days := int(day.Sub(previous) / oneDay); closest == 0 || days < closest {
				closest = days
			}
		}
		if closest == 1 {
			return closest
		}
		previous = day
		cursor = day.Add(24*time.Hour - time.Second)
	}
}

// executionWindowMaxPeriods bounds how many constant-offset periods of a time
// zone ExecutionWindowOpensAt walks, about two per year with daylight saving.
const executionWindowMaxPeriods = 64

// ExecutionWindowOpensAt returns from when the window is open at from, and
// otherwise the next instant at which it opens. An execution window is a cron
// expression whose matching minutes are open, read on the local clock of
// timezone (UTC when empty): a local time that daylight saving skips never
// opens it, and a local time that occurs twice opens it both times.
func ExecutionWindowOpensAt(expr, timezone string, from time.Time) (time.Time, error) {
	if timezone == "" {
		timezone = "UTC"
	}
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return time.Time{}, fmt.Errorf("load execution window timezone: %w", err)
	}
	schedule, err := ParseCron(cron.NewParser(cron.Minute|cron.Hour|cron.Dom|cron.Month|cron.Dow), expr)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse execution window: %w", err)
	}

	cursor := from
	for range executionWindowMaxPeriods {
		// Within one period the offset is constant, so a fixed zone reads the
		// local clock without any transition to trip over.
		local := cursor.In(loc)
		_, offset := local.Zone()
		_, periodEnd := local.ZoneBounds()
		wall := cursor.In(time.FixedZone(timezone, offset))

		open := schedule.Next(wall.Truncate(time.Minute).Add(-time.Second))
		if open.IsZero() {
			return time.Time{}, ErrWindowNeverOpens
		}
		if periodEnd.IsZero() || open.Before(periodEnd) {
			if open.After(from) {
				return open.In(loc), nil
			}
			return from, nil
		}
		cursor = periodEnd
	}
	return time.Time{}, ErrWindowNeverOpens
}
