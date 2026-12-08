package workflow

import (
	"cmp"
	"context"
	"errors"
	"slices"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// definition is the steps of one workflow snapshot with the lookups every step
// transition needs. It is shared between transitions and never changed.
type definition struct {
	steps      []domain.WorkflowStep
	stepByRef  map[string]domain.WorkflowStep
	stepIndex  map[string]int
	dependents map[string][]string
}

func newDefinition(steps []domain.WorkflowStep) *definition {
	d := &definition{
		steps:      steps,
		stepByRef:  make(map[string]domain.WorkflowStep, len(steps)),
		stepIndex:  make(map[string]int, len(steps)),
		dependents: dependentsByRef(steps),
	}
	for i := range steps {
		d.stepByRef[steps[i].StepRef] = steps[i]
		d.stepIndex[steps[i].StepRef] = i
	}
	return d
}

// snapshotKey carries the project because a snapshot is read within one.
type snapshotKey struct {
	projectID  string
	snapshotID string
}

type snapshotCache = straitcache.Tier[snapshotKey, *definition]

// snapshotCacheSteps bounds the cache by the steps it holds.
const snapshotCacheSteps = 100_000

var errSnapshotNotFound = errors.New("workflow snapshot not found")

func newSnapshotCache() *snapshotCache {
	return straitcache.NewTier[snapshotKey, *definition](straitcache.TierConfig[snapshotKey, *definition]{
		Name:          "workflow_snapshot_definition",
		Consistency:   straitcache.Immutable,
		MaximumWeight: snapshotCacheSteps,
		Weigher: func(_ snapshotKey, d *definition) uint32 {
			return uint32(max(1, min(len(d.steps), snapshotCacheSteps))) // #nosec G115 -- bounded above.
		},
		DisableL2: true,
	})
}

// snapshotDefinition reads and parses a snapshot once: it never changes.
func (s *StepCallback) snapshotDefinition(ctx context.Context, run *domain.WorkflowRun) (*definition, error) {
	load := func(ctx context.Context, key snapshotKey) (*definition, error) {
		scope, err := projectScopeOf(key.projectID)
		if err != nil {
			return nil, err
		}
		snapshot, err := s.store.GetWorkflowSnapshotScoped(ctx, scope, key.snapshotID)
		if err != nil {
			return nil, err
		}
		if snapshot == nil {
			return nil, errSnapshotNotFound
		}
		parsed, err := storepkg.ParseSnapshotDefinition(snapshot.Definition)
		if err != nil {
			return nil, err
		}
		return newDefinition(parsed.Steps), nil
	}
	key := snapshotKey{projectID: run.ProjectID, snapshotID: run.WorkflowSnapshotID}
	if s.snapshots == nil {
		return load(ctx, key)
	}
	return s.snapshots.Get(ctx, key, load)
}

// sortStepRuns orders steps the way they are listed: by creation, then ref.
func sortStepRuns(steps []domain.WorkflowStepRun) {
	slices.SortStableFunc(steps, func(a, b domain.WorkflowStepRun) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.StepRef, b.StepRef))
	})
}
