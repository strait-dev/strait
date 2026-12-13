package config

import "fmt"

// DBMinConnsForPoolSplit is the smallest DB_MAX_CONNS that is split into one
// pool per path. Below it one pool serves every path.
const DBMinConnsForPoolSplit = 16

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
