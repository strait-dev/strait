package store

// CostAnalytics holds aggregated cost data for a project over a time range.
type CostAnalytics struct {
	TotalSpendMicrousd int64       `json:"total_spend_microusd"`
	RunCount           int         `json:"run_count"`
	ByJob              []CostByJob `json:"by_job"`

	ReportedCostMicrousd int64 `json:"reported_cost_microusd" doc:"What runs reported they spent themselves. It is never charged for and is not part of total_spend_microusd."`
}

// CostByJob breaks down cost by job.
type CostByJob struct {
	JobID        string `json:"job_id"`
	JobSlug      string `json:"job_slug"`
	CostMicrousd int64  `json:"cost_microusd"`
	RunCount     int    `json:"run_count"`
}

// CostTrendPoint is a single data point in a cost time-series.
type CostTrendPoint struct {
	Period        string `json:"period"`
	SpendMicrousd int64  `json:"spend_microusd"`
	RunCount      int    `json:"run_count"`

	ReportedCostMicrousd int64 `json:"reported_cost_microusd" doc:"What runs reported they spent themselves in the period. It is never charged for and is not part of spend_microusd."`
}

// TopCostItem represents a top-cost entity (job, etc).
type TopCostItem struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	ItemType     string `json:"item_type"`
	CostMicrousd int64  `json:"cost_microusd"`
	RunCount     int    `json:"run_count"`
}

// CostOutlier represents a run whose cost significantly exceeds the average for its job.
type CostOutlier struct {
	RunID           string  `json:"run_id"`
	JobID           string  `json:"job_id"`
	CostMicrousd    int64   `json:"cost_microusd"`
	AvgCostMicrousd float64 `json:"avg_cost_microusd"`
	StddevMicrousd  float64 `json:"stddev_cost_microusd"`
	DeviationsAbove float64 `json:"deviations_above_avg"`
}
