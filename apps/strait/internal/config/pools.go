package config

import "fmt"

// DBMinConnsForPoolSplit is the smallest DB_MAX_CONNS that is split into one
// pool per path. Below it one pool serves every path.
const DBMinConnsForPoolSplit = 16

// DBMinConnsForLockSessions is the smallest DB_MAX_CONNS that keeps the lock sessions of an engine
// apart from the connections of its work. Below it the locks can hold every connection that the
// work under them waits for.
const DBMinConnsForLockSessions int32 = 6

// DBResidentLockSessions is how many loops of an engine keep their lock session for as long as
// they lead: the schedule leader and the queue ticker. The passes of the other loops share what
// is left of the lock sessions.
const DBResidentLockSessions int32 = 2

// validateLockSessions refuses an engine whose pool has no room for lock sessions of their own, and
// lock sessions of which the resident loops would leave none to the others: the reaper and the
// retention would never run.
func validateLockSessions(c *Config) []error {
	if c.Mode != ModeEngine && c.Mode != ModeAll {
		return nil
	}
	const least = DBResidentLockSessions + 1
	var errs []error
	if c.DBMaxConns > 0 && c.DBMaxConns < DBMinConnsForLockSessions {
		errs = append(errs, fmt.Errorf("DB_MAX_CONNS must be >= %d in mode %s, got %d", DBMinConnsForLockSessions, c.Mode, c.DBMaxConns))
	}
	if c.DBLockMaxConns > 0 && c.DBLockMaxConns < least {
		errs = append(errs, fmt.Errorf("DB_LOCK_MAX_CONNS must be 0 or >= %d, got %d", least, c.DBLockMaxConns))
	}
	return errs
}

// validatePoolSizes refuses a size for a single pool when there is no split.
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
		if size.conns > 0 && c.DBMaxConns < DBMinConnsForPoolSplit {
			errs = append(errs, fmt.Errorf("%s needs DB_MAX_CONNS of at least %d, got %d",
				size.name, DBMinConnsForPoolSplit, c.DBMaxConns))
		}
	}
	return errs
}
