package store

// ApprovalStats contains aggregate statistics for the approvals of pipeline steps.
type ApprovalStats struct {
	TotalRequested      int     `json:"total_requested"`
	TotalApproved       int     `json:"total_approved"`
	TotalTimedOut       int     `json:"total_timed_out"`
	TotalPending        int     `json:"total_pending"`
	AvgApprovalTimeSecs float64 `json:"avg_approval_time_secs"`
}
