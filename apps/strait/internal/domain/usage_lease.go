package domain

import "time"

// UsageCommitted is what one window of a meter holds: what is counted, and what nodes
// still hold leased and may count without asking again.
type UsageCommitted struct {
	Used   int64
	Leased int64
}

// UsageLeaseLimit is a limit window a leased slice must fit in. LastStretch is the end of
// the limit that is never leased.
type UsageLeaseLimit struct {
	From        time.Time
	To          time.Time
	Limit       int64
	LastStretch int64
}

// UsageLeaseGrant asks for a slice of a meter's allowance on one day.
type UsageLeaseGrant struct {
	// LockKey is the advisory lock that exact limit checks of the meter take.
	LockKey string
	// LeaseID is the lease the node already holds, or empty.
	LeaseID string
	Meter   UsageMeter
	Day     time.Time
	// Limits are the windows the slice must fit. None means the lease only counts.
	Limits []UsageLeaseLimit
	// A slice is at most one Share-th of what is left, and at most MaxSlice.
	Share    int64
	MaxSlice int64
	TTL      time.Duration
}

// UsageLeaseSlice is what a grant gave. LeaseID is empty when nothing is left to lease.
// Amount is zero for a lease that only counts.
type UsageLeaseSlice struct {
	LeaseID string
	Amount  int64
}

// UsageDailyAmount is a project's total of one meter on one day.
type UsageDailyAmount struct {
	Day    time.Time
	Meter  UsageMeter
	Amount int64
}
