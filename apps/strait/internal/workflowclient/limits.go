package workflowclient

import "time"

// The limits of the protocol that a client has to keep. They are those of limits.json, and a test
// compares the two.
const (
	maxInlineBytes   = 256 << 10
	maxValueBytes    = 10 << 20
	maxErrorBytes    = 64 << 10
	maxSaveBytes     = 1 << 20
	maxSaveSteps     = 100
	maxSavesInFlight = 8
	maxCallBytes     = 4 << 20
	// maxBranches is the most a project may set. The limit of the project is in each call.
	maxBranches         = 1000
	maxNameRunes        = 255
	maxBranchBytes      = 2048
	maxEventKeyRunes    = 512
	maxCodeVersionBytes = 128
	// maxIDBytes bounds run_id and idempotency_key.
	maxIDBytes        = 128
	maxJSONDepth      = 100
	maxWait           = 30 * 24 * time.Hour
	maxMessageRunes   = 1024
	maxInteger        = 1<<53 - 1
	maxCallTime       = 24 * time.Hour
	signatureWindow   = 300 * time.Second
	claimMemory       = 10 * time.Minute
	claimMemorySize   = 10_000
	saveRetryFirst    = 100 * time.Millisecond
	saveRetryMost     = 5 * time.Second
	saveAnswerTimeout = 10 * time.Second
)

// maxAnswerBytes bounds one answer of Strait in memory. An answer to 100 repeated steps can hold 100
// saved results of the largest inline size and a megabyte of resolved waits.
const maxAnswerBytes = maxSaveSteps*maxInlineBytes + 8<<20
