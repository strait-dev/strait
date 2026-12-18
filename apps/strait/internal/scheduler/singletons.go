package scheduler

import (
	"cmp"
	"time"

	"strait/internal/config"
	"strait/internal/store"
)

// The session advisory lock of every loop this package runs. The store holds the
// two its own sessions take. A number is never reused: during a deploy the old
// and the new version must ask for the same lock.
const (
	debounceAdvisoryLockID           int64 = 900001
	batchAdvisoryLockID              int64 = 900002
	anomalyMonitorLockID             int64 = 900_100_003
	sloEvaluatorLockID               int64 = 900_100_022
	retentionRunsLockID              int64 = 900_100_050
	retentionKeysLockID              int64 = 900_100_051
	retentionEngineLockID            int64 = 900_100_052
	retentionPurgeLockID             int64 = 900_100_053
	retentionConnectionsLockID       int64 = 900_100_054
	retentionBuffersLockID           int64 = 900_100_055
	retentionAlertsLockID            int64 = 900_100_056
	retentionEventsLockID            int64 = 900_100_057
	retentionRecordsLockID           int64 = 900_100_058
	retentionDeliveriesLockID        int64 = 900_100_059
	cronLeaderLockID                 int64 = 900_100_061
	dependencyReleaseLockID          int64 = 900_100_070
	pipelineRepairLockID             int64 = 900_100_071
	reaperHousekeepingLockID         int64 = 900_100_072
	LateResultsLockID                int64 = 900_100_073
	QueueTickerLockID                int64 = 900_100_074
	bigValueSweepLockID              int64 = 900_100_075
	apiKeyRotationLockID             int64 = 900_100_076
	retentionDeploymentsLockID       int64 = 900_100_077
	reaperAdvisoryLockID             int64 = 0x5374726169745265
	statsAggregatorLockID            int64 = 0x5374726169745361
	indexMaintainerAdvisoryLockID    int64 = 0x5374726169744978
	promoterAdvisoryLockID           int64 = 0x5374706F6D6F7465
	partitionEnsurerAdvisoryLockID   int64 = 0x5450727448454E00
	partitionReclaimerAdvisoryLockID int64 = 0x5374507274526563
	planDriftAdvisoryLockID          int64 = 0x53745064526674
	dlqAgeOutAdvisoryLockID          int64 = 0x5374446C5130
)

// FailoverTarget is how soon after its holder's process dies a singleton has to
// run on another process (ADR 0003).
const FailoverTarget = 45 * time.Second

// The components of the server (the table of cmd/strait) that start singletons.
const (
	schedulerComponentName   = "scheduler"
	outboxRelayComponentName = "outbox relay"
	queueTickerComponentName = "queue ticker"
)

// The loops whose name is also the loop label of their duration metrics.
const (
	reaperName             = "reaper"
	pipelineRepairName     = "pipeline_repair"
	reaperHousekeepingName = "reaper_housekeeping"
	apiKeyRotationName     = "api_key_rotation"
	statsAggregatorName    = "stats_aggregator"
)

// LateResultsName is the job that applies the worker results whose engine died. cmd/strait
// builds it.
const LateResultsName = "late_worker_results"

// QueueTickerName is the background of the ready-event log: its ticks, the redelivery of
// returned events and the rotation of its tables. cmd/strait starts it.
const QueueTickerName = "queue_ticker"

// Singleton is one loop that runs on one process at a time: the holder of its
// session advisory lock.
type Singleton struct {
	// Name is the loop's name in logs and check-ins, and the singleton label of
	// its metrics.
	Name   string
	LockID int64
	// Owner is the module whose code runs under the lock.
	Owner string
	// Component is the part of the server that starts the loop, and Modes are the
	// modes that run it. An api or gateway process runs none (ADR 0003).
	Component string
	Modes     []string
	// Bound is the longest the loop goes without a holder after the holder's
	// process is killed while another one runs. The kill ends the session, which
	// frees the lock, so Bound is how often each process asks for the lock with the
	// shipped settings. A holder whose network goes silent keeps the lock for up to
	// the Lease of store.DefaultLockSessionLiveness first.
	Bound time.Duration
}

// FailsOverInTarget reports whether another process holds the lock within
// FailoverTarget of a kill. The other singletons pass so rarely that their work
// waits for the next pass, for which the lock is free within the target.
func (s Singleton) FailsOverInTarget() bool { return s.Bound <= FailoverTarget }

// Singletons returns every singleton. A loop that takes a session lock and is
// not here fails TestTRIG034_EveryLeaderLockIsInTheLivenessTable.
func Singletons() []Singleton {
	singletons := []Singleton{
		{Name: "outbox_relay", LockID: store.OutboxRelayLockID, Bound: time.Second, Owner: "events", Component: outboxRelayComponentName},
		{Name: "timers", LockID: store.TimerLeaderLockID, Bound: store.TimerIdleInterval, Owner: "pipeline"},
		{Name: "due_runs", LockID: store.DueRunLeaderLockID, Bound: store.TimerIdleInterval},
		{Name: "cron_leader", LockID: cronLeaderLockID, Bound: leaderRetryInterval},
		{Name: QueueTickerName, LockID: QueueTickerLockID, Bound: leaderRetryInterval, Owner: "queue", Component: queueTickerComponentName},
		{Name: "debounce_poller", LockID: debounceAdvisoryLockID, Bound: time.Second},
		{Name: "batch_flusher", LockID: batchAdvisoryLockID, Bound: time.Second},
		{Name: reaperName, LockID: reaperAdvisoryLockID, Bound: 5 * time.Second},
		{Name: LateResultsName, LockID: LateResultsLockID, Bound: 10 * time.Second, Owner: "workers"},
		{Name: "dependency_release", LockID: dependencyReleaseLockID, Bound: defaultDependencyReleaseInterval},
		{Name: pipelineRepairName, LockID: pipelineRepairLockID, Bound: 30 * time.Second},
		{Name: reaperHousekeepingName, LockID: reaperHousekeepingLockID, Bound: 30 * time.Second},
		{Name: apiKeyRotationName, LockID: apiKeyRotationLockID, Bound: 30 * time.Second},
		{Name: "retention_records", LockID: retentionRecordsLockID, Bound: 30 * time.Second},
		{Name: "priority_promoter", LockID: promoterAdvisoryLockID, Bound: defaultPromoteInterval},
		{Name: bigValueSweepName, LockID: bigValueSweepLockID, Bound: bigValueSweepInterval, Owner: "bigvalue"},
		{Name: "announce_project_deletes", LockID: retentionAlertsLockID, Bound: time.Minute},
		{Name: "retention_runs", LockID: retentionRunsLockID, Bound: 5 * time.Minute},
		{Name: "sweep_keys", LockID: retentionKeysLockID, Bound: 5 * time.Minute},
		{Name: "slo_evaluator", LockID: sloEvaluatorLockID, Bound: defaultSLOEvaluatorInterval},
		{Name: "retention_events", LockID: retentionEventsLockID, Bound: 10 * time.Minute},
		{Name: "retention_deliveries", LockID: retentionDeliveriesLockID, Bound: 10 * time.Minute},
		{Name: "sweep_engine", LockID: retentionEngineLockID, Bound: 15 * time.Minute},
		{Name: "sweep_buffers", LockID: retentionBuffersLockID, Bound: 15 * time.Minute},
		{Name: "anomaly_monitor", LockID: anomalyMonitorLockID, Bound: 15 * time.Minute},
		{Name: "purge_project", LockID: retentionPurgeLockID, Bound: time.Hour},
		{Name: "retention_deployments", LockID: retentionDeploymentsLockID, Bound: time.Hour},
		{Name: "purge_connections", LockID: retentionConnectionsLockID, Bound: time.Hour},
		{Name: statsAggregatorName, LockID: statsAggregatorLockID, Bound: time.Hour},
		{Name: "index_maintainer", LockID: indexMaintainerAdvisoryLockID, Bound: 24 * time.Hour},
		{Name: "partition_ensurer", LockID: partitionEnsurerAdvisoryLockID, Bound: defaultPartitionEnsureInterval},
		// Off unless PARTITION_RECLAIM_ENABLED is set.
		{Name: "partition_reclaimer", LockID: partitionReclaimerAdvisoryLockID, Bound: defaultPartitionReclaimInterval},
		{Name: "plan_drift_monitor", LockID: planDriftAdvisoryLockID, Bound: defaultPlanDriftInterval},
		{Name: "dlq_age_out", LockID: dlqAgeOutAdvisoryLockID, Bound: defaultDLQAgeOutInterval},
	}
	for i := range singletons {
		s := &singletons[i]
		s.Owner = cmp.Or(s.Owner, "scheduler")
		s.Component = cmp.Or(s.Component, schedulerComponentName)
		s.Modes = []string{config.ModeEngine, config.ModeAll}
	}
	return singletons
}
