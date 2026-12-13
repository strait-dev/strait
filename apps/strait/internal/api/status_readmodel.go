package api

import (
	"context"
	"maps"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
)

type runStatusVersionStore interface {
	GetRunWithCacheVersion(ctx context.Context, id string) (*domain.JobRun, int64, error)
}

type workflowRunStatusVersionStore interface {
	GetWorkflowRunWithCacheVersion(ctx context.Context, id string) (*domain.WorkflowRun, int64, error)
}

func cloneJobRunForStatusCache(run *domain.JobRun) *domain.JobRun {
	if run == nil {
		return nil
	}
	cp := *run
	cp.Tags = cloneStringMap(run.Tags)
	cp.Metadata = cloneStringMap(run.Metadata)
	cp.Payload = append([]byte(nil), run.Payload...)
	cp.Result = append([]byte(nil), run.Result...)
	return &cp
}

func cloneWorkflowRunForStatusCache(run *domain.WorkflowRun) *domain.WorkflowRun {
	if run == nil {
		return nil
	}
	cp := *run
	cp.Tags = cloneStringMap(run.Tags)
	cp.Payload = append([]byte(nil), run.Payload...)
	cp.TraceContext = cloneStringMap(run.TraceContext)
	return &cp
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}

func (s *Server) getRunWithStatusReadModel(ctx context.Context, id string) (*domain.JobRun, error) {
	return statusReadThrough(ctx, s.runStatusReadModel, id,
		func(run *domain.JobRun) bool { return run.Status.IsFinal() },
		s.loadRunForStatusReadModel)
}

func (s *Server) getWorkflowRunWithStatusReadModel(ctx context.Context, id string) (*domain.WorkflowRun, error) {
	return statusReadThrough(ctx, s.workflowRunStatusReadModel, id,
		func(run *domain.WorkflowRun) bool { return run.Status.IsTerminal() },
		s.loadWorkflowRunForStatusReadModel)
}

// statusReadThrough serves a run from the status read model, which may be nil. A
// cached run that is final is served as it is. A live one is checked against the
// database and replaced when that is newer or final, and still served when the
// database cannot be read.
func statusReadThrough[T any](
	ctx context.Context,
	model *straitcache.ReadModel[*T],
	id string,
	final func(*T) bool,
	load func(context.Context, string) (*T, int64, error),
) (*T, error) {
	if model != nil {
		if cached, err := model.Get(ctx, id); err == nil && cached.Value != nil {
			return refreshCachedStatus(ctx, model, id, cached, final, load), nil
		}
	}
	run, version, err := load(ctx, id)
	if err != nil {
		return nil, err
	}
	if model != nil {
		_ = model.SetIfColdVersion(ctx, id, run, version)
	}
	return run, nil
}

// refreshCachedStatus answers for a run the read model holds.
func refreshCachedStatus[T any](
	ctx context.Context,
	model *straitcache.ReadModel[*T],
	id string,
	cached straitcache.Versioned[*T],
	final func(*T) bool,
	load func(context.Context, string) (*T, int64, error),
) *T {
	if final(cached.Value) {
		return cached.Value
	}
	fresh, version, err := load(ctx, id)
	if err == nil && fresh != nil && (version > cached.Version || final(fresh)) {
		_, _ = model.CompareAndSet(ctx, id, fresh, version)
		return fresh
	}
	return cached.Value
}

func (s *Server) loadRunForStatusReadModel(ctx context.Context, id string) (*domain.JobRun, int64, error) {
	if store, ok := s.store.(runStatusVersionStore); ok {
		run, version, err := store.GetRunWithCacheVersion(ctx, id)
		if err != nil {
			return nil, 0, err
		}
		return run, statusReadModelVersion(version), nil
	}
	run, err := s.runStore().GetRun(ctx, id)
	if err != nil {
		return nil, 0, err
	}
	if run == nil {
		return nil, 1, nil
	}
	return run, statusReadModelVersion(run.CacheVersion), nil
}

func (s *Server) loadWorkflowRunForStatusReadModel(ctx context.Context, id string) (*domain.WorkflowRun, int64, error) {
	if store, ok := s.store.(workflowRunStatusVersionStore); ok {
		run, version, err := store.GetWorkflowRunWithCacheVersion(ctx, id)
		if err != nil {
			return nil, 0, err
		}
		return run, statusReadModelVersion(version), nil
	}
	run, err := s.workflowRunStore().GetWorkflowRun(ctx, id)
	if err != nil {
		return nil, 0, err
	}
	if run == nil {
		return nil, 1, nil
	}
	return run, statusReadModelVersion(run.CacheVersion), nil
}

func statusReadModelVersion(version int64) int64 {
	if version <= 0 {
		return 1
	}
	return version
}

type statusReadModels struct {
	run         *straitcache.ReadModel[*domain.JobRun]
	workflowRun *straitcache.ReadModel[*domain.WorkflowRun]
}

func newStatusReadModels(client redis.Cmdable, ttl time.Duration) statusReadModels {
	if client == nil || ttl <= 0 {
		return statusReadModels{}
	}
	return statusReadModels{
		run: straitcache.NewReadModel[*domain.JobRun](straitcache.ReadModelConfig[*domain.JobRun]{
			Client:    client,
			Namespace: "status_job_run",
			TTL:       ttl,
			Clone:     cloneJobRunForStatusCache,
			Sanitize:  cloneJobRunForStatusCache,
		}),
		workflowRun: straitcache.NewReadModel[*domain.WorkflowRun](straitcache.ReadModelConfig[*domain.WorkflowRun]{
			Client:    client,
			Namespace: "status_workflow_run",
			TTL:       ttl,
			Clone:     cloneWorkflowRunForStatusCache,
			Sanitize:  cloneWorkflowRunForStatusCache,
		}),
	}
}
