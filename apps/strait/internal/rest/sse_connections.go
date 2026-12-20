package rest

import "sync"

// sseConnections counts the open event streams of this process, which are
// limited in all and per project. A project without a stream takes no memory.
type sseConnections struct {
	mu        sync.Mutex
	total     int64
	byProject map[string]int64
}

// acquire takes a place for a stream of the project, unless that would pass a
// limit.
func (c *sseConnections) acquire(projectID string, maxTotal, maxProject int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.total >= maxTotal || c.byProject[projectID] >= maxProject {
		return false
	}
	if c.byProject == nil {
		c.byProject = make(map[string]int64)
	}
	c.total++
	c.byProject[projectID]++
	return true
}

func (c *sseConnections) release(projectID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total--
	c.byProject[projectID]--
	if c.byProject[projectID] <= 0 {
		delete(c.byProject, projectID)
	}
}
