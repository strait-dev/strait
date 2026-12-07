package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"strait/internal/store"
)

// DLQ cap enforcement.
//
// A project or a job can be configured with maximum DLQ depth. When a
// failure is about to move a run into dead_letter and the depth is at or
// above the cap, one of two overflow policies kicks in:
//
//   - drop_oldest: soft-delete the oldest visible dead_letter row for the
//     same (project, job) via MaskOldestDLQRow, then let the new failure
//     enter the DLQ normally.
//   - reject: the caller should not transition to dead_letter; the
//     enforcer reports ErrDLQOverflow and the executor ends the run failed,
//     with its failure reason and the overflow stated in its error.

// DLQOverflowPolicy selects the behavior when a DLQ cap is reached.
type DLQOverflowPolicy string

const (
	DLQOverflowDropOldest DLQOverflowPolicy = "drop_oldest"
	DLQOverflowReject     DLQOverflowPolicy = "reject"
)

// ErrDLQOverflow is returned by DLQCapEnforcer.EnforceBeforeTransition when
// the cap is full under the reject policy.
var ErrDLQOverflow = errors.New("dlq overflow: cap reached")

// DLQCapStore is the minimal store surface the enforcer needs. Satisfied
// by *store.Queries.
type DLQCapStore interface {
	DLQDepth(ctx context.Context, projectID, jobID string) (int, error)
	DLQDepthByProject(ctx context.Context, projectID string) (int, error)
	MaskOldestDLQRow(ctx context.Context, projectID, jobID string) (string, error)
	DLQDepths(ctx context.Context, scopes []store.DLQScope) (store.DLQCounts, error)
	MaskDLQOverflow(ctx context.Context, drop map[store.DLQScope]int) (int64, error)
}

var _ DLQCapStore = (*store.Queries)(nil)

// DLQCapConfig holds enforcement thresholds.
type DLQCapConfig struct {
	MaxPerProject int
	MaxPerJob     int
	Policy        DLQOverflowPolicy
}

// DLQCapEnforcer wraps the store with cap enforcement logic.
type DLQCapEnforcer struct {
	store         DLQCapStore
	config        DLQCapConfig
	logger        *slog.Logger
	overflowCount atomic.Int64
	droppedCount  atomic.Int64
}

// NewDLQCapEnforcer constructs an enforcer. Invalid policies default to
// drop_oldest.
func NewDLQCapEnforcer(s DLQCapStore, cfg DLQCapConfig, logger *slog.Logger) *DLQCapEnforcer {
	cfg.Policy = normalizeDLQOverflowPolicy(cfg.Policy)
	if logger == nil {
		logger = slog.Default()
	}
	return &DLQCapEnforcer{store: s, config: cfg, logger: logger}
}

func normalizeDLQOverflowPolicy(policy DLQOverflowPolicy) DLQOverflowPolicy {
	switch policy {
	case DLQOverflowDropOldest, DLQOverflowReject:
		return policy
	default:
		return DLQOverflowDropOldest
	}
}

// OverflowCount returns the number of overflow events observed. For tests.
func (e *DLQCapEnforcer) OverflowCount() int64 { return e.overflowCount.Load() }

// DroppedCount returns the number of drop_oldest rows masked by the
// enforcer. For tests.
func (e *DLQCapEnforcer) DroppedCount() int64 { return e.droppedCount.Load() }

// EnforceBeforeTransition consults the DLQ depth counters and takes action
// according to the configured policy. Returns (proceed, err):
//
//   - proceed=true, err=nil: the caller should transition the run to
//     dead_letter as planned.
//   - proceed=false, err=ErrDLQOverflow: the caller should transition the
//     run to a supported non-DLQ terminal status instead.
//   - err=<other>: unexpected store failure; the caller should fail open
//     (transition anyway) and log.
func (e *DLQCapEnforcer) EnforceBeforeTransition(ctx context.Context, projectID, jobID string) (bool, error) {
	if e == nil {
		return true, nil
	}
	if e.config.MaxPerJob <= 0 && e.config.MaxPerProject <= 0 {
		return true, nil
	}

	if e.config.MaxPerJob > 0 {
		jobDepth, err := e.store.DLQDepth(ctx, projectID, jobID)
		if err != nil {
			return true, err
		}
		if jobDepth >= e.config.MaxPerJob {
			return e.handleOverflow(ctx, projectID, jobID, "per_job", jobDepth)
		}
	}

	if e.config.MaxPerProject > 0 {
		projDepth, err := e.store.DLQDepthByProject(ctx, projectID)
		if err != nil {
			return true, err
		}
		if projDepth >= e.config.MaxPerProject {
			return e.handleOverflow(ctx, projectID, jobID, "per_project", projDepth)
		}
	}

	return true, nil
}

func (e *DLQCapEnforcer) handleOverflow(ctx context.Context, projectID, jobID, scope string, depth int) (bool, error) {
	switch e.config.Policy {
	case DLQOverflowDropOldest:
		masked, err := e.store.MaskOldestDLQRow(ctx, projectID, jobID)
		if err != nil {
			e.logger.Warn("dlq drop_oldest mask failed; failing open",
				"project_id", projectID, "job_id", jobID, "error", err,
			)
			return true, err
		}
		if masked != "" {
			e.droppedCount.Add(1)
			e.logger.Info("dlq overflow: dropped oldest row",
				"project_id", projectID, "job_id", jobID,
				"masked_id", masked, "scope", scope, "depth", depth,
			)
		}
		return true, nil
	case DLQOverflowReject:
		e.overflowCount.Add(1)
		e.logger.Warn("dlq overflow: rejecting",
			"project_id", projectID, "job_id", jobID,
			"scope", scope, "depth", depth,
		)
		return false, ErrDLQOverflow
	default:
		return true, nil
	}
}

// AdmitDeadLetters decides, in order, which of the runs about to be dead-lettered together may
// enter. Only the reject policy turns a run away; drop_oldest admits every run and makes room in
// TrimDeadLetters once they are in. With an error the depths could not be read and every run is
// admitted.
func (e *DLQCapEnforcer) AdmitDeadLetters(ctx context.Context, scopes []store.DLQScope) ([]bool, error) {
	admitted := make([]bool, len(scopes))
	for i := range admitted {
		admitted[i] = true
	}
	if !e.capped() || e.config.Policy != DLQOverflowReject || len(scopes) == 0 {
		return admitted, nil
	}
	depths, err := e.store.DLQDepths(ctx, scopes)
	if err != nil {
		return admitted, fmt.Errorf("admit dead letters: %w", err)
	}
	rejected := 0
	for i, scope := range scopes {
		if e.full(depths, scope) {
			admitted[i] = false
			rejected++
			continue
		}
		depths.Jobs[scope]++
		depths.Projects[scope.ProjectID]++
	}
	if rejected > 0 {
		e.overflowCount.Add(int64(rejected))
		e.logger.Warn("dlq overflow: rejecting", "runs", rejected)
	}
	return admitted, nil
}

// TrimDeadLetters masks, under drop_oldest, what the runs that entered the queue pushed past a
// cap: one of the oldest of the same job for each run that found its job or project full, which
// is what EnforceBeforeTransition does one run at a time. It is called after they entered, so a
// batch larger than a cap can mask its own oldest.
func (e *DLQCapEnforcer) TrimDeadLetters(ctx context.Context, entered []store.DLQScope) error {
	if !e.capped() || e.config.Policy != DLQOverflowDropOldest || len(entered) == 0 {
		return nil
	}
	depths, err := e.store.DLQDepths(ctx, entered)
	if err != nil {
		return fmt.Errorf("trim dead letters: %w", err)
	}
	// Rewind to the depths the first of them found.
	for _, scope := range entered {
		depths.Jobs[scope]--
		depths.Projects[scope.ProjectID]--
	}
	drop := make(map[store.DLQScope]int)
	for _, scope := range entered {
		if e.full(depths, scope) && depths.Jobs[scope] > 0 {
			drop[scope]++
			depths.Jobs[scope]--
			depths.Projects[scope.ProjectID]--
		}
		depths.Jobs[scope]++
		depths.Projects[scope.ProjectID]++
	}
	if len(drop) == 0 {
		return nil
	}
	masked, err := e.store.MaskDLQOverflow(ctx, drop)
	if err != nil {
		return fmt.Errorf("trim dead letters: %w", err)
	}
	e.droppedCount.Add(masked)
	e.logger.Info("dlq overflow: dropped oldest rows", "rows", masked, "jobs", len(drop))
	return nil
}

func (e *DLQCapEnforcer) capped() bool {
	return e != nil && (e.config.MaxPerJob > 0 || e.config.MaxPerProject > 0)
}

func (e *DLQCapEnforcer) full(depths store.DLQCounts, scope store.DLQScope) bool {
	return (e.config.MaxPerJob > 0 && depths.Jobs[scope] >= e.config.MaxPerJob) ||
		(e.config.MaxPerProject > 0 && depths.Projects[scope.ProjectID] >= e.config.MaxPerProject)
}
