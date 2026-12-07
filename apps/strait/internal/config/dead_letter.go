package config

import "strait/internal/deadletter"

// DeadLetterLimits returns the run dead-letter caps this server is configured with.
func (c Config) DeadLetterLimits() deadletter.Limits {
	return deadletter.Limits{
		MaxPerJob:     c.DLQMaxPerJob,
		MaxPerProject: c.DLQMaxPerProject,
		Policy:        deadletter.Policy(c.DLQOverflowPolicy),
	}
}
