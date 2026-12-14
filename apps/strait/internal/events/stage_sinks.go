package events

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// stageNotificationPayload is what a channel receives about a step.
type stageNotificationPayload struct {
	PipelineID    string `json:"pipeline_id"`
	PipelineRunID string `json:"pipeline_run_id"`
	StepRef       string `json:"step_ref"`
	StepRunID     string `json:"step_run_id"`
	Status        string `json:"status"`
	TriggeredAt   string `json:"triggered_at"`
}

// decodeStage reads a step run moving to a state its stage notifications can ask
// for. A step run that a retry creates as completed did not run, and its event is
// not one of a changed state.
func decodeStage(event store.OutboxEvent) (pipelineStepPayload, bool) {
	if event.Topic != topicStepRunStateChanged {
		return pipelineStepPayload{}, false
	}
	// A skipped step never started, so what decodeRanStep reports about it is not asked.
	step, _ := decodeRanStep(event)
	return step, step.StepRunID != "" && stageEventType(step.State) != ""
}

// stageEventType is the event type a channel gets a step's new state as, or "" for a
// state no step can ask to tell.
func stageEventType(state domain.StepRunStatus) string {
	switch state {
	case domain.StepCompleted, domain.StepFailed, domain.StepSkipped:
		return "step." + string(state)
	default:
		return ""
	}
}

// stageWanted reports whether the step's definition asks to tell of the state. A
// field that is missing or null asks for nothing.
func stageWanted(raw json.RawMessage, state domain.StepRunStatus) (bool, error) {
	var config domain.StageNotificationConfig
	if len(raw) == 0 {
		return false, nil
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		return false, fmt.Errorf("read stage_notifications: %w", err)
	}
	return state == domain.StepCompleted && config.OnComplete ||
		state == domain.StepFailed && config.OnFailure ||
		state == domain.StepSkipped && config.OnSkipped, nil
}

// listStages reads what the definitions ask of the steps a channel could hear of.
func listStages(ctx context.Context, tx Store, events []*batchEvent) (map[string]store.OutboxStepStage, error) {
	var stepRunIDs []string
	for _, e := range events {
		if e.stage != nil && len(e.channels) > 0 {
			stepRunIDs = append(stepRunIDs, e.stage.StepRunID)
		}
	}
	if len(stepRunIDs) == 0 {
		return nil, nil //nolint:nilnil // nothing to load; reading a nil map is safe
	}
	slices.Sort(stepRunIDs)
	stages, err := tx.ListOutboxStepStages(ctx, relayScope, slices.Compact(stepRunIDs))
	if err != nil {
		return nil, fmt.Errorf("load stage notifications: %w", err)
	}
	return stages, nil
}

// buildStage gives the event one delivery for each channel that hears of the step's
// pipeline run. A definition that cannot be read is logged and tells nobody: trying
// again would not mend it, and it must not hold up the events behind it.
func (r *Relay) buildStage(e *batchEvent, stage store.OutboxStepStage, due time.Time) error {
	if stage.ProjectID != e.event.ProjectID {
		return nil
	}
	wanted, err := stageWanted(stage.Config, e.stage.State)
	if err != nil {
		r.cfg.Logger.Warn("step has stage notifications that cannot be read",
			"pipeline_id", e.stage.PipelineID, "step_ref", e.stage.StepRef, "error", err)
		return nil
	}
	if !wanted {
		return nil
	}
	payload, err := json.Marshal(stageNotificationPayload{
		PipelineID: e.stage.PipelineID, PipelineRunID: e.stage.PipelineRunID, StepRef: e.stage.StepRef,
		StepRunID: e.stage.StepRunID, Status: string(e.stage.State), TriggeredAt: e.event.CreatedAt.UTC().Format(time.RFC3339),
	})
	if err != nil {
		return &sinkError{sink: sinkNotification, err: fmt.Errorf("marshal stage notification payload: %w", err)}
	}
	e.notifications = channelDeliveries(e, stage.EnvironmentID, stageEventType(e.stage.State), payload, due)
	return nil
}
