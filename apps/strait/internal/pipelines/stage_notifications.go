package pipelines

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// StageNotifier sends notifications on step state transitions.
type StageNotifier struct {
	store  stageNotifierStore
	logger *slog.Logger
}

type stageNotifierStore interface {
	ListEnabledNotificationChannelsScoped(ctx context.Context, scope storepkg.ProjectScope) ([]domain.NotificationChannel, error)
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
}

// NewStageNotifier creates a new StageNotifier.
func NewStageNotifier(store stageNotifierStore, logger *slog.Logger) *StageNotifier {
	if logger == nil {
		logger = slog.Default()
	}
	return &StageNotifier{store: store, logger: logger}
}

// NotifyStepTransition sends notifications for a step state change if the step
// has stage_notifications configured and the transition matches.
func (n *StageNotifier) NotifyStepTransition(
	ctx context.Context,
	step *domain.PipelineStep,
	stepRun *domain.PipelineStepRun,
	wfRun *domain.PipelineRun,
	newStatus domain.StepRunStatus,
) {
	if step == nil || len(step.StageNotifications) == 0 {
		return
	}

	eventType, ok := stageEventType(newStatus)
	if !ok {
		return
	}

	cfg, err := parseStageNotificationConfig(step.StageNotifications)
	if err != nil {
		n.logger.Warn("invalid stage_notifications config",
			"step_ref", step.StepRef,
			"error", err,
		)
		return
	}

	if !stageNotificationWanted(cfg, newStatus) {
		return
	}

	scope, err := projectScopeOf(wfRun.ProjectID)
	if err != nil {
		n.logger.Warn("failed to scope notification channels for stage notification",
			"project_id", wfRun.ProjectID,
			"error", err,
		)
		return
	}
	channels, err := n.store.ListEnabledNotificationChannelsScoped(ctx, scope)
	if err != nil {
		n.logger.Warn("failed to list notification channels for stage notification",
			"project_id", wfRun.ProjectID,
			"error", err,
		)
		return
	}

	channels = lo.Filter(channels, func(ch domain.NotificationChannel, _ int) bool { return ch.Receives(wfRun.EnvironmentID) })
	if len(channels) == 0 {
		return
	}

	payload, _ := marshalStageNotificationPayload(wfRun.PipelineID, wfRun.ID, step.StepRef, stepRun.ID, string(newStatus), time.Now().UTC())

	n.deliver(ctx, channels, eventType, wfRun.ProjectID, step.StepRef, newStatus, payload)
}

// deliver queues one delivery per channel and logs each that fails.
func (n *StageNotifier) deliver(
	ctx context.Context,
	channels []domain.NotificationChannel,
	eventType, projectID, stepRef string,
	status domain.StepRunStatus,
	payload []byte,
) {
	for i := range channels {
		ch := &channels[i]
		delivery := &domain.NotificationDelivery{
			ChannelID:   ch.ID,
			ProjectID:   projectID,
			EventType:   eventType,
			Payload:     payload,
			Status:      "pending",
			MaxAttempts: 3,
		}
		if createErr := n.store.CreateNotificationDelivery(ctx, delivery); createErr != nil {
			n.logger.Warn("failed to create stage notification delivery",
				"channel_id", ch.ID,
				"event_type", eventType,
				"step_ref", stepRef,
				"error", createErr,
			)
		}
	}

	n.logger.Info("stage notification enqueued",
		"step_ref", stepRef,
		"status", string(status),
		"event_type", eventType,
		"channels", strconv.Itoa(len(channels)),
	)
}

// stageEventType names the event of a step status. Only a step that ended by
// completing, failing or being skipped has one.
func stageEventType(status domain.StepRunStatus) (string, bool) {
	switch status {
	case domain.StepCompleted:
		return "step.completed", true
	case domain.StepFailed:
		return "step.failed", true
	case domain.StepSkipped:
		return "step.skipped", true
	default:
		return "", false
	}
}

func stageNotificationWanted(cfg domain.StageNotificationConfig, status domain.StepRunStatus) bool {
	switch status {
	case domain.StepCompleted:
		return cfg.OnComplete
	case domain.StepFailed:
		return cfg.OnFailure
	case domain.StepSkipped:
		return cfg.OnSkipped
	default:
		return false
	}
}

func parseStageNotificationConfig(raw []byte) (domain.StageNotificationConfig, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return domain.StageNotificationConfig{}, errors.New("empty stage notification config")
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return domain.StageNotificationConfig{}, nil
	}
	if trimmed[0] != '{' || !gjson.ValidBytes(trimmed) {
		return domain.StageNotificationConfig{}, errors.New("invalid stage notification config")
	}

	onComplete, err := stageNotificationBool(trimmed, "on_complete")
	if err != nil {
		return domain.StageNotificationConfig{}, err
	}
	onFailure, err := stageNotificationBool(trimmed, "on_failure")
	if err != nil {
		return domain.StageNotificationConfig{}, err
	}
	onSkipped, err := stageNotificationBool(trimmed, "on_skipped")
	if err != nil {
		return domain.StageNotificationConfig{}, err
	}
	return domain.StageNotificationConfig{
		OnComplete: onComplete,
		OnFailure:  onFailure,
		OnSkipped:  onSkipped,
	}, nil
}

func stageNotificationBool(raw []byte, field string) (bool, error) {
	value := gjson.GetBytes(raw, field)
	if !value.Exists() || value.Type == gjson.Null {
		return false, nil
	}
	switch value.Type {
	case gjson.True:
		return true, nil
	case gjson.False:
		return false, nil
	default:
		return false, fmt.Errorf("stage notification field %s must be a bool", field)
	}
}

type stageNotificationPayload struct {
	PipelineID    string `json:"pipeline_id"`
	PipelineRunID string `json:"pipeline_run_id"`
	StepRef       string `json:"step_ref"`
	StepRunID     string `json:"step_run_id"`
	Status        string `json:"status"`
	TriggeredAt   string `json:"triggered_at"`
}

func marshalStageNotificationPayload(pipelineID, pipelineRunID, stepRef, stepRunID, status string, triggeredAt time.Time) ([]byte, error) {
	return json.Marshal(stageNotificationPayload{
		PipelineID:    pipelineID,
		PipelineRunID: pipelineRunID,
		StepRef:       stepRef,
		StepRunID:     stepRunID,
		Status:        status,
		TriggeredAt:   triggeredAt.Format(time.RFC3339),
	})
}
