package domain

// DLQScope names the dead-letter queue a run enters: its job's, inside its project's.
type DLQScope struct {
	ProjectID string
	JobID     string
}

// DLQCounts holds the dead letters still in the queue of a set of jobs and of their projects.
type DLQCounts struct {
	Jobs     map[DLQScope]int
	Projects map[string]int
}

// DLQLimits are the dead letters a job and a project keep under drop_oldest, trimmed by the
// move that adds one. A maximum of zero is no limit, and zero limits trim nothing.
type DLQLimits struct {
	MaxPerJob     int
	MaxPerProject int
}
