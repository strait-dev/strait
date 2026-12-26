package runs

import (
	"maps"
	"time"

	"strait/internal/domain"
)

// startGrace is the time past its attempt timeout that a run of a job with no
// TTL may wait for its first start.
const startGrace = time.Minute

// Spec is what one source of runs chooses about a run. The job decides the rest.
type Spec struct {
	// Run holds the choices of the source: what triggered the run, its payload,
	// priority, key, links and overrides, and the tags and metadata that go over
	// the job's.
	Run domain.JobRun
	// JobDefaults gives the run what a job gives a run asked of it: the job's tags
	// and default run metadata under the run's own, and a start deadline. A run
	// that a run spawns or continues, and one that undoes a pipeline step, carries
	// only what its source gives it.
	JobDefaults bool
	// OwnMetadata says the caller hands Run.Metadata to the run. The caller must
	// not keep, read or mutate that map after NewRun and no other run may share
	// it. With JobDefaults the run then merges the job's DefaultRunMetadata into
	// that map instead of allocating another one, keeping the run's own entries
	// on top. Without OwnMetadata NewRun never aliases Run.Metadata or the job's
	// map, so a caller or test that mutates either stays independent.
	OwnMetadata bool
	// TTL is the start deadline the caller asked for. Zero takes the job's, then
	// DefaultTTL, then the job's attempt timeout plus a minute.
	TTL, DefaultTTL time.Duration
	// Now is when the run was asked for. Zero is the time of the call.
	Now time.Time
}

// NewRun builds a run of job. The run is scheduled when its time is ahead of
// Spec.Now and queued otherwise. A source that has not read the job passes its id
// and project alone, and the insert pins the version, queue and execution mode.
//
//nolint:gocritic // by value: the run is built from a copy, so no source sees its spec change
func NewRun(job *domain.Job, spec Spec) *domain.JobRun {
	run := spec.Run
	if run.ID == "" {
		run.ID = domain.NewIDString()
	}
	run.JobID, run.ProjectID = job.ID, job.ProjectID
	run.Attempt = 1
	run.JobVersion, run.JobVersionID = job.Version, job.VersionID
	run.ExecutionMode, run.QueueName = job.ExecutionMode, job.Queue
	run.JobEnvironmentID = job.EnvironmentID

	now := spec.Now
	if now.IsZero() {
		now = time.Now()
	}
	due := now
	run.Status = domain.RunStateQueued
	if run.ScheduledAt != nil && run.ScheduledAt.After(now) {
		due = *run.ScheduledAt
		run.Status = domain.RunStateScheduled
	}

	if !spec.JobDefaults {
		run.Tags = maps.Clone(run.Tags)
		if !spec.OwnMetadata {
			run.Metadata = maps.Clone(run.Metadata)
		}
		return &run
	}
	run.Tags = over(job.Tags, run.Tags)
	if spec.OwnMetadata {
		run.Metadata = overOwned(job.DefaultRunMetadata, run.Metadata)
	} else {
		run.Metadata = over(job.DefaultRunMetadata, run.Metadata)
	}
	expiresAt := StartDeadline(job, spec.TTL, spec.DefaultTTL, due)
	run.ExpiresAt = &expiresAt
	return &run
}

// StartDeadline is when a run of job that is due at due ends expired if it has
// not started. ttl is what the caller asked for and defaultTTL the server's.
func StartDeadline(job *domain.Job, ttl, defaultTTL time.Duration, due time.Time) time.Time {
	switch {
	case ttl > 0:
		return due.Add(ttl)
	case job.RunTTLSecs > 0:
		return due.Add(time.Duration(job.RunTTLSecs) * time.Second)
	case defaultTTL > 0:
		return due.Add(defaultTTL)
	default:
		return due.Add(time.Duration(job.TimeoutSecs)*time.Second + startGrace)
	}
}

// over returns a new map of base with the entries of top over it, or nil when
// both are empty.
func over(base, top map[string]string) map[string]string {
	if len(base)+len(top) == 0 {
		return nil
	}
	merged := make(map[string]string, len(base)+len(top))
	maps.Copy(merged, base)
	maps.Copy(merged, top)
	return merged
}

// overOwned is over for a top map the run already owns: it fills missing base
// entries in place when top exists, and copies base only when top is nil so the
// run never aliases the job's map.
func overOwned(base, owned map[string]string) map[string]string {
	if len(base)+len(owned) == 0 {
		return nil
	}
	if len(base) == 0 {
		return owned
	}
	if owned == nil {
		return maps.Clone(base)
	}
	for key, value := range base {
		if _, ok := owned[key]; !ok {
			owned[key] = value
		}
	}
	return owned
}
