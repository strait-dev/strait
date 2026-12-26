package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
)

type SDKResourceSnapshotRequest struct {
	CPUPercent     float64 `json:"cpu_percent"`
	MemoryMB       float64 `json:"memory_mb"`
	MemoryLimitMB  float64 `json:"memory_limit_mb"`
	NetworkRxBytes int64   `json:"network_rx_bytes"`
	NetworkTxBytes int64   `json:"network_tx_bytes"`
}
type SDKResourceSnapshotInput struct {
	RunID string `path:"run_id"`
	Body  SDKResourceSnapshotRequest
}

// SDKResourceSnapshotResponse is the sample as it was taken in.
type SDKResourceSnapshotResponse struct {
	domain.RunResourceSnapshot

	Stored bool `json:"stored" doc:"Whether the sample was stored, which is while debug mode of the run is on. A sample that was not stored has an empty id."`
}
type SDKResourceSnapshotOutput struct{ Body *SDKResourceSnapshotResponse }

func (s *Server) handleSDKResourceSnapshot(ctx context.Context, input *SDKResourceSnapshotInput) (*SDKResourceSnapshotOutput, error) {
	req := input.Body
	snapshot := &domain.RunResourceSnapshot{RunID: input.RunID, CPUPercent: req.CPUPercent, MemoryMB: req.MemoryMB, MemoryLimitMB: req.MemoryLimitMB, NetworkRxBytes: req.NetworkRxBytes, NetworkTxBytes: req.NetworkTxBytes}
	stored, err := s.storesResourceSamples(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	if stored {
		err = s.sdkStore().CreateRunResourceSnapshotForActiveRun(ctx, runTokenScope(ctx), snapshot, runTokenAttemptFromContext(ctx))
	} else {
		snapshot.CreatedAt = time.Now().UTC()
	}
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return nil, sdkErr
		}
		return nil, internalError("failed to create resource snapshot", err)
	}
	// The warning is an event of the run like any other, so it does not wait for debug mode.
	if req.MemoryLimitMB > 0 && req.MemoryMB > req.MemoryLimitMB*0.9 {
		data, _ := marshalSDKOOMRiskData(req.MemoryMB, req.MemoryLimitMB)
		event := &domain.RunEvent{RunID: input.RunID, Type: domain.EventType("resource.oom_risk"), Level: "warn", Message: fmt.Sprintf("memory usage %.0fMB exceeds 90%% of limit %.0fMB", req.MemoryMB, req.MemoryLimitMB), Data: json.RawMessage(data)}
		_ = s.sdkStore().InsertEventForActiveRun(ctx, runTokenScope(ctx), event, runTokenAttemptFromContext(ctx))
	}
	return &SDKResourceSnapshotOutput{Body: &SDKResourceSnapshotResponse{RunResourceSnapshot: *snapshot, Stored: stored}}, nil
}

// storesResourceSamples reports whether the run keeps the resource samples it sends. Debug mode decides it
// and nothing else: checkpoints and events are stored either way. It refuses a token whose run moved on.
func (s *Server) storesResourceSamples(ctx context.Context, runID string) (bool, error) {
	stored, err := s.sdkStore().IsActiveRunInDebugMode(ctx, runTokenScope(ctx), runID, runTokenAttemptFromContext(ctx))
	if err != nil {
		if sdkErr := s.guardedSDKMutationError(ctx, err); sdkErr != nil {
			return false, sdkErr
		}
		return false, internalError("failed to store resource sample", err)
	}
	return stored, nil
}
