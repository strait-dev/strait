package clickhouse

import "time"

// WithReadTimeout returns a copy of the store with another time limit. For tests of other packages.
func (s *AnalyticsStore) WithReadTimeout(limit time.Duration) *AnalyticsStore {
	copied := *s
	copied.timeout = limit
	return &copied
}
