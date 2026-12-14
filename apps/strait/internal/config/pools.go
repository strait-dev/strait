package config

import "fmt"

// DBMinConnsForPoolSplit is the smallest DB_MAX_CONNS that is split into one
// pool per path. Below it one pool serves every path.
const DBMinConnsForPoolSplit = 16

// DBResidentLockSessions is how many loops of an engine keep their lock session for as long as
// they lead: the schedule leader and the queue ticker. The passes of the other loops share what
// is left of the lock sessions.
const DBResidentLockSessions int32 = 2

// validateLockSessions refuses a pool in which the resident loops would leave no session to the
// others: the reaper and the retention would never run.
func validateLockSessions(c *Config) []error {
	if c.Mode != ModeEngine && c.Mode != ModeAll {
		return nil
	}
	const least = DBResidentLockSessions + 1
	var errs []error
	if c.DBMaxConns > 0 && c.DBMaxConns < least {
		errs = append(errs, fmt.Errorf("DB_MAX_CONNS must be >= %d in mode %s, got %d", least, c.Mode, c.DBMaxConns))
	}
	if c.DBLockMaxConns > 0 && c.DBLockMaxConns < least {
		errs = append(errs, fmt.Errorf("DB_LOCK_MAX_CONNS must be 0 or >= %d, got %d", least, c.DBLockMaxConns))
	}
	return errs
}

// validatePoolSizes checks the sizes set for single pools.
func validatePoolSizes(c *Config) []error {
	var errs []error
	for _, size := range []struct {
		name  string
		conns int32
	}{
		{name: "DB_API_MAX_CONNS", conns: c.DBAPIMaxConns},
		{name: "DB_TRIGGER_MAX_CONNS", conns: c.DBTriggerMaxConns},
		{name: "DB_DISPATCH_MAX_CONNS", conns: c.DBDispatchMaxConns},
		{name: "DB_TIMER_MAX_CONNS", conns: c.DBTimerMaxConns},
		{name: "DB_BACKGROUND_MAX_CONNS", conns: c.DBBackgroundMaxConns},
		{name: "DB_ANALYTICS_MAX_CONNS", conns: c.DBAnalyticsMaxConns},
		{name: "DB_LOCK_MAX_CONNS", conns: c.DBLockMaxConns},
	} {
		switch {
		case size.conns < 0:
			errs = append(errs, fmt.Errorf("%s must be >= 0, got %d", size.name, size.conns))
		case size.conns > 0 && c.DBMaxConns < DBMinConnsForPoolSplit:
			errs = append(errs, fmt.Errorf("%s needs DB_MAX_CONNS of at least %d, got %d",
				size.name, DBMinConnsForPoolSplit, c.DBMaxConns))
		}
	}
	return errs
}
