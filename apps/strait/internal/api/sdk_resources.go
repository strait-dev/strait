package api

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

type SDKResourcesRequest struct {
	MemoryMB      float64 `json:"memory_mb"`
	MemoryPercent float64 `json:"memory_percent"`
	CPUPercent    float64 `json:"cpu_percent"`
}
type SDKResourcesInput struct {
	RunID string `path:"runID"`
	Body  SDKResourcesRequest
}
type SDKResourcesOutput struct{ Body map[string]string }

// The memory use, in percent, at which a resource sample is logged louder.
const (
	memoryCriticalPercent = 90
	memoryWarningPercent  = 80
)

func (s *Server) handleSDKResources(ctx context.Context, input *SDKResourcesInput) (*SDKResourcesOutput, error) {
	req := input.Body
	if req.MemoryMB < 0 {
		return nil, huma.Error400BadRequest("memory_mb must be non-negative")
	}
	if req.MemoryPercent < 0 || req.MemoryPercent > 100 {
		return nil, huma.Error400BadRequest("memory_percent must be between 0 and 100")
	}
	if req.CPUPercent < 0 || req.CPUPercent > 100 {
		return nil, huma.Error400BadRequest("cpu_percent must be between 0 and 100")
	}
	data, _ := marshalSDKResourceSampleData(req.MemoryMB, req.MemoryPercent, req.CPUPercent)
	level := wordInfo
	message := fmt.Sprintf("memory: %.1fMB (%.1f%%), cpu: %.1f%%", req.MemoryMB, req.MemoryPercent, req.CPUPercent)
	if req.MemoryPercent >= memoryCriticalPercent {
		level = fieldError
		message = fmt.Sprintf("memory pressure critical: %.1fMB (%.1f%%)", req.MemoryMB, req.MemoryPercent)
	} else if req.MemoryPercent >= memoryWarningPercent {
		level = "warn"
		message = fmt.Sprintf("memory pressure warning: %.1fMB (%.1f%%)", req.MemoryMB, req.MemoryPercent)
	}
	event := &domain.RunEvent{RunID: input.RunID, Type: domain.EventType("resource_sample"), Level: level, Message: message, Data: json.RawMessage(data)}
	err := s.sdkStore().InsertEventForActiveRun(ctx, runTokenScope(ctx), event, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to store resource sample", err)
	}
	return &SDKResourcesOutput{Body: map[string]string{fieldStatus: "ok"}}, nil
}
