// Package pgtuning is the one place the PostgreSQL server settings Strait is measured and shipped
// with are written down. The self-host compose file, the test containers, the deployment guide
// and the startup check all read the same table.
package pgtuning

// Rule says how a server's value is compared with a setting's Value.
type Rule int

const (
	// Equal matches Value, or one of Setting.Also.
	Equal Rule = iota
	// AtLeast matches any value that is not smaller than Value.
	AtLeast
	// AtMost matches any value that is not larger than Value.
	AtMost
)

// Level is how loudly the startup check reports a setting that differs.
type Level int

const (
	// Warn is for a setting that costs durability or a large share of throughput.
	Warn Level = iota
	// Info is for a setting that depends on the hardware or on what else reads the database.
	Info
)

// Setting is one server setting with the value Strait recommends.
type Setting struct {
	Name string
	// Value is the recommendation in the spelling postgresql.conf accepts, such as "15min".
	Value string
	Rule  Rule
	// Also lists other values an Equal setting accepts.
	Also  []string
	Level Level
	// Why is the measured reason, in the words the guide uses.
	Why string
}

// Recommended returns the settings, in the order the guide lists them. The caller owns the slice.
//
// The values come from BenchmarkTriggerToComplete in internal/queue, run on one harness with
// STRAIT_TEST_POSTGRES_ARGS changing one server setting at a time. apps/docs/guides/deployment.mdx
// has the numbers.
func Recommended() []Setting {
	return []Setting{
		{
			Name: "wal_level", Value: "replica", Rule: Equal, Also: nil, Level: Info,
			Why: "logical logs every updated row in full and costs about 20 percent more WAL per run; " +
				"set it to logical only when a logical replication consumer reads this database",
		},
		{
			Name: "wal_compression", Value: "lz4", Rule: Equal, Also: []string{"zstd"}, Level: Warn,
			Why: "compresses the full-page images a checkpoint makes the next writes log, 20 to 22 percent " +
				"less WAL per run right after a checkpoint",
		},
		{
			Name: "full_page_writes", Value: "on", Rule: Equal, Level: Warn,
			Why: "off saves 9 percent of WAL and risks a torn page after a crash; it is never recommended",
		},
		{
			Name: "fsync", Value: "on", Rule: Equal, Level: Warn,
			Why: "off loses committed runs on a crash",
		},
		{
			Name: "synchronous_commit", Value: "on", Rule: Equal, Level: Warn,
			Why: "run state, the outbox, and the audit log must be durable when the call returns; only " +
				"heartbeats commit asynchronously, and they ask for it themselves",
		},
		{
			Name: "checkpoint_timeout", Value: "15min", Rule: AtLeast, Level: Warn,
			Why: "every checkpoint makes the next write of each page log a full page image, which is a third " +
				"more WAL per run when checkpoints are as close together as the writes",
		},
		{
			Name: "max_wal_size", Value: "4GB", Rule: AtLeast, Level: Warn,
			Why: "a checkpoint that WAL volume forces ends the 15 minute spacing early; size it to " +
				"the WAL written in checkpoint_timeout",
		},
		{
			Name: "autovacuum", Value: "on", Rule: Equal, Level: Warn,
			Why: "the hot tables carry their own thresholds and need the daemon that reads them",
		},
		{
			Name: "shared_buffers", Value: "256MB", Rule: AtLeast, Level: Info,
			Why: "about a quarter of memory; no effect on WAL, and none on latency until the hot tables " +
				"no longer fit",
		},
		{
			Name: "effective_io_concurrency", Value: "200", Rule: AtLeast, Level: Info,
			Why: "for SSD and NVMe; no effect measured on the memory-resident harness",
		},
		{
			Name: "random_page_cost", Value: "1.1", Rule: AtMost, Level: Info,
			Why: "for SSD and NVMe, so the planner prefers the run indexes over a scan",
		},
	}
}
