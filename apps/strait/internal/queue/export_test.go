package queue

// ClaimSQLForTest is the claim statement, for the test of its plan.
var ClaimSQLForTest = pgQueClaimSQL

// LookSQLForTest is the look ahead of a claim, and LookIndexOnlySQLForTest the setting it is
// planned with, for the test of its plan.
var (
	LookSQLForTest          = pgQueLookSQL
	LookIndexOnlySQLForTest = pgQueLookIndexOnlySQL
)
