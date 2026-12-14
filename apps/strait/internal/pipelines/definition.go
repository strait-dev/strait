package pipelines

import (
	"cmp"
	"context"
	"slices"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// definition is the steps of one pipeline snapshot with the lookups every step
// transition needs. It is shared between transitions and never changed.
type definition struct {
	steps      []domain.PipelineStep
	stepByRef  map[string]domain.PipelineStep
	stepIndex  map[string]int
	dependents map[string][]string
}

func newDefinition(steps []domain.PipelineStep) *definition {
	d := &definition{
		steps:      steps,
		stepByRef:  make(map[string]domain.PipelineStep, len(steps)),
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

func newSnapshotCache() *snapshotCache {
	return straitcache.NewTier[snapshotKey, *definition](straitcache.TierConfig[snapshotKey, *definition]{
		Name:          "pipeline_snapshot_definition",
		Consistency:   straitcache.Immutable,
		MaximumWeight: snapshotCacheSteps,
		Weigher: func(_ snapshotKey, d *definition) uint32 {
			return uint32(max(1, min(len(d.steps), snapshotCacheSteps))) // #nosec G115 -- bounded above.
		},
		DisableL2: true,
	})
}

// snapshotDefinition reads and parses a snapshot once: it never changes.
func (s *StepCallback) snapshotDefinition(ctx context.Context, run *domain.PipelineRun) (*definition, error) {
	load := func(ctx context.Context, key snapshotKey) (*definition, error) {
		scope, err := projectScopeOf(key.projectID)
		if err != nil {
			return nil, err
		}
		snapshot, err := s.store.GetPipelineSnapshotScoped(ctx, scope, key.snapshotID)
		if err != nil {
			return nil, err
		}
		if snapshot == nil {
			return nil, storepkg.ErrPipelineSnapshotNotFound
		}
		parsed, err := storepkg.ParseSnapshotDefinition(snapshot.Definition)
		if err != nil {
			return nil, err
		}
		return newDefinition(parsed.Steps), nil
	}
	key := snapshotKey{projectID: run.ProjectID, snapshotID: run.PipelineSnapshotID}
	if s.snapshots == nil {
		return load(ctx, key)
	}
	return s.snapshots.Get(ctx, key, load)
}

// sortStepRuns orders steps the way they are listed: by creation, then ref.
func sortStepRuns(steps []domain.PipelineStepRun) {
	slices.SortStableFunc(steps, func(a, b domain.PipelineStepRun) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.StepRef, b.StepRef))
	})
}
