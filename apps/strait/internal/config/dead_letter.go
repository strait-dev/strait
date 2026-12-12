package config

import "strait/internal/deadletter"

// DeadLetterLimits returns the run dead-letter caps this server is configured with.
//
//nolint:gocritic // a value receiver, as every Config method: a Config printed by value must still be redacted
func (c Config) DeadLetterLimits() deadletter.Limits {
	return deadletter.Limits{
		MaxPerJob:     c.DLQMaxPerJob,
		MaxPerProject: c.DLQMaxPerProject,
		Policy:        deadletter.Policy(c.DLQOverflowPolicy),
	}
}
