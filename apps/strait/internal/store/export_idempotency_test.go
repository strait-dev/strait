package store

// IdempotencyLocksForTest are the advisory locks of a key. Test-only.
func IdempotencyLocksForTest(projectID, key string) [2]int64 {
	return idempotencyAdvisoryKeys(projectID, key)
}
