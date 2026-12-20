package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type SDKSetMemoryRequest struct {
	Value   json.RawMessage `json:"value" validate:"required"`
	TTLSecs *int            `json:"ttl_secs,omitempty"`
}
type SDKSetMemoryInput struct {
	RunID string `path:"run_id"`
	Key   string `path:"memory_key"`
	Body  SDKSetMemoryRequest
}
type SDKSetMemoryOutput struct{ Body *domain.JobMemory }

const maxMemoryKeyLength = 256

// maxMemoryTTLSecs is the longest time to live a duration holds, 292 years.
const maxMemoryTTLSecs = int64(math.MaxInt64 / time.Second)

const (
	defaultMemoryPerKeyBytes = 1 << 20
	defaultMemoryPerJobBytes = 10 << 20
)

func (s *Server) handleSDKSetMemory(ctx context.Context, input *SDKSetMemoryInput) (*SDKSetMemoryOutput, error) {
	key := input.Key
	if len(key) > maxMemoryKeyLength {
		return nil, huma.Error400BadRequest("memory key must be 256 characters or fewer")
	}
	req := input.Body
	if req.TTLSecs != nil && int64(*req.TTLSecs) > maxMemoryTTLSecs {
		return nil, huma.Error400BadRequest(fmt.Sprintf("ttl_secs must be at most %d", maxMemoryTTLSecs))
	}
	run, err := s.tenantRun(ctx, input.RunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get run", err)
	}
	maxPerKey, maxPerJob, err := s.jobMemoryLimits(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}
	var ttlExpiresAt *time.Time
	if req.TTLSecs != nil && *req.TTLSecs > 0 {
		t := time.Now().Add(time.Duration(*req.TTLSecs) * time.Second)
		ttlExpiresAt = &t
	}
	mem := &domain.JobMemory{JobID: run.JobID, ProjectID: run.ProjectID, MemoryKey: key, Value: req.Value, SizeBytes: len(req.Value), TTLExpiresAt: ttlExpiresAt}
	err = s.sdkStore().UpsertJobMemoryWithQuotaForActiveRun(ctx, runTokenScope(ctx), input.RunID, mem, maxPerKey, maxPerJob, runTokenAttemptFromContext(ctx))
	if err != nil {
		return nil, s.memoryWriteError(ctx, err)
	}
	return &SDKSetMemoryOutput{Body: mem}, nil
}

// jobMemoryLimits are the project's memory limits, or the defaults.
func (s *Server) jobMemoryLimits(ctx context.Context, projectID string) (maxPerKey, maxPerJob int, err error) {
	quota, err := s.quotaCache.Get(ctx, projectID)
	if err != nil {
		return 0, 0, internalError("failed to get project quota", err)
	}
	maxPerKey, maxPerJob = defaultMemoryPerKeyBytes, defaultMemoryPerJobBytes
	if quota != nil {
		if quota.MaxMemoryPerKeyBytes > 0 {
			maxPerKey = quota.MaxMemoryPerKeyBytes
		}
		if quota.MaxMemoryPerJobBytes > 0 {
			maxPerJob = quota.MaxMemoryPerJobBytes
		}
	}
	return maxPerKey, maxPerJob, nil
}

func (s *Server) memoryWriteError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, store.ErrRunConflict), errors.Is(err, store.ErrRunNotFound):
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return sdkErr
		}
		return runNotActive()
	case errors.Is(err, store.ErrJobMemoryPerKeyLimitExceeded):
		return huma.Error400BadRequest("value exceeds per-key memory limit")
	case errors.Is(err, store.ErrJobMemoryPerJobLimitExceeded):
		return huma.Error400BadRequest("value exceeds per-job memory limit")
	default:
		return internalError("failed to upsert job memory", err)
	}
}

type SDKGetMemoryInput struct {
	RunID string `path:"run_id"`
	Key   string `path:"memory_key"`
}
type SDKGetMemoryOutput struct{ Body *domain.JobMemory }

func (s *Server) handleSDKGetMemory(ctx context.Context, input *SDKGetMemoryInput) (*SDKGetMemoryOutput, error) {
	run, err := s.tenantRun(ctx, input.RunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get run", err)
	}
	if run == nil {
		return nil, huma.Error404NotFound("run not found")
	}
	mem, err := s.sdkStore().GetJobMemoryForActiveRun(ctx, runTokenScope(ctx), input.RunID, run.JobID, input.Key, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to get job memory", err)
	}
	if mem == nil {
		return nil, huma.Error404NotFound("memory key not found")
	}
	return &SDKGetMemoryOutput{Body: mem}, nil
}

type SDKListMemoryOutput struct{ Body Page[domain.JobMemory] }

func (s *Server) handleSDKListMemory(ctx context.Context, input *SDKRunIDInput) (*SDKListMemoryOutput, error) {
	run, err := s.tenantRun(ctx, input.RunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get run", err)
	}
	items, err := s.sdkStore().ListJobMemoryForActiveRun(ctx, runTokenScope(ctx), input.RunID, run.JobID, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to list job memory", err)
	}
	return &SDKListMemoryOutput{Body: wholeList(items)}, nil
}

type SDKDeleteMemoryInput struct {
	RunID string `path:"run_id"`
	Key   string `path:"memory_key"`
}

func (s *Server) handleSDKDeleteMemory(ctx context.Context, input *SDKDeleteMemoryInput) (*struct{}, error) {
	run, err := s.tenantRun(ctx, input.RunID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			return nil, huma.Error404NotFound("run not found")
		}
		return nil, internalError("failed to get run", err)
	}
	deleteErr := s.sdkStore().DeleteJobMemoryForActiveRun(ctx, runTokenScope(ctx), input.RunID, run.JobID, input.Key, runTokenAttemptFromContext(ctx))
	if deleteErr != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, deleteErr); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to delete job memory", deleteErr)
	}
	return noBody[struct{}]()
}
