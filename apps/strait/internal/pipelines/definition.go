package pipelines

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// definition is the steps one run executes with the lookups every step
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

// definitionKey names what a run executes: a version, which never changes, and the step overrides of
// its trigger. It carries the project because a version is read within one.
type definitionKey struct {
	projectID  string
	pipelineID string
	version    int
	// overrides is the JSON of the step overrides, empty for a run without any.
	overrides string
}

type definitionCache = straitcache.Tier[definitionKey, *definition]

// definitionCacheSteps bounds the cache by the steps it holds.
const definitionCacheSteps = 100_000

func newDefinitionLookups() *definitionCache {
	return straitcache.NewTier[definitionKey, *definition](straitcache.TierConfig[definitionKey, *definition]{
		Name:          "pipeline_definition_lookups",
		Consistency:   straitcache.Immutable,
		MaximumWeight: definitionCacheSteps,
		Weigher: func(_ definitionKey, d *definition) uint32 {
			return uint32(max(1, min(len(d.steps), definitionCacheSteps))) // #nosec G115 -- bounded above.
		},
		DisableL2: true,
	})
}

// loadDefinition reads the steps of the version the run is pinned to. Nothing else can define them: a
// version that cannot be read fails the caller.
func (s *StepCallback) loadDefinition(ctx context.Context, run *domain.PipelineRun) (*definition, error) {
	key := definitionKey{projectID: run.ProjectID, pipelineID: run.PipelineID, version: run.PipelineVersion}
	if len(run.StepOverrides) > 0 {
		overrides, err := json.Marshal(run.StepOverrides)
		if err != nil {
			return nil, fmt.Errorf("marshal step overrides: %w", err)
		}
		key.overrides = string(overrides)
	}
	load := func(ctx context.Context, key definitionKey) (*definition, error) {
		steps, err := s.listStepsByPipelineVersion(ctx, key.projectID, key.pipelineID, key.version)
		if err != nil {
			return nil, fmt.Errorf("list steps by pipeline version: %w", err)
		}
		if len(steps) == 0 {
			return nil, fmt.Errorf("steps of pipeline %s version %d: %w", key.pipelineID, key.version, storepkg.ErrPipelineVersionNotFound)
		}
		if steps, err = ApplyStepOverrides(steps, run.StepOverrides); err != nil {
			return nil, fmt.Errorf("apply step overrides: %w", err)
		}
		return newDefinition(steps), nil
	}
	if s.definitions == nil {
		return load(ctx, key)
	}
	return s.definitions.Get(ctx, key, load)
}

// sortStepRuns orders steps the way they are listed: by creation, then ref.
func sortStepRuns(steps []domain.PipelineStepRun) {
	slices.SortStableFunc(steps, func(a, b domain.PipelineStepRun) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.StepRef, b.StepRef))
	})
}
