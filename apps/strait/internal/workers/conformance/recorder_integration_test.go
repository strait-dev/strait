//go:build integration

package conformance

import "slices"

// newRecorder follows the streams of a worker that no script describes. A message the state table of the
// protocol refuses is still a divergence.
func newRecorder() *checker {
	return &checker{vars: bindings{}, record: true, changed: make(chan struct{})}
}

// taken returns a copy of the messages taken, with their fields.
func (c *checker) taken() []Step {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.transcript)
}

// divergence returns the divergence of the session, or nil.
func (c *checker) divergence() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.diverged == nil {
		return nil
	}
	return c.diverged
}
