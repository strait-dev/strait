package pipelines

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type mockStageNotifierStore struct {
	mu         sync.Mutex
	channels   []domain.NotificationChannel
	deliveries []domain.NotificationDelivery
	channelErr error
	deliverErr error
	listCalls  int
}

func (m *mockStageNotifierStore) ListEnabledNotificationChannels(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listCalls++
	if m.channelErr != nil {
		return nil, m.channelErr
	}
	return m.channels, nil
}

func (m *mockStageNotifierStore) CreateNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deliverErr != nil {
		return m.deliverErr
	}
	m.deliveries = append(m.deliveries, *d)
	return nil
}

func TestStageNotification_OnStepCompleted_PIPE186(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{
			{ID: "ch-1", ProjectID: "proj-1", ChannelType: "webhook"},
		},
	}
	notifier := NewStageNotifier(store, nil)

	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`{"on_complete":true}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", PipelineID: "wf-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepCompleted)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Len(t, store.
		deliveries,
		1)
	assert.Equal(t,
		"step.completed",
		store.deliveries[0].EventType,
	)
}

func TestStageNotification_OnStepFailed(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{
			{ID: "ch-1", ProjectID: "proj-1"},
		},
	}
	notifier := NewStageNotifier(store, nil)

	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`{"on_failure":true}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepFailed)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Len(t, store.
		deliveries,
		1)
	assert.Equal(t,
		"step.failed",
		store.deliveries[0].EventType,
	)
}

func TestStageNotification_NoChannelsConfigured(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: nil,
	}
	notifier := NewStageNotifier(store, nil)

	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`{"on_complete":true}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepCompleted)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Empty(t, store.
		deliveries)
}

func TestStageNotification_MultipleChannels(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{
			{ID: "ch-1", ProjectID: "proj-1", ChannelType: "webhook"},
			{ID: "ch-2", ProjectID: "proj-1", ChannelType: "slack"},
		},
	}
	notifier := NewStageNotifier(store, nil)

	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`{"on_complete":true}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepCompleted)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Len(t, store.
		deliveries,
		2)
}

func TestStageNotification_NoNotificationsConfigured(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{
			{ID: "ch-1"},
		},
	}
	notifier := NewStageNotifier(store, nil)

	// No StageNotifications on step.
	step := &domain.PipelineStep{StepRef: "charge"}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepCompleted)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Empty(t, store.
		deliveries)
}

func TestStageNotification_CompletedNotConfiguredForFailure(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{{ID: "ch-1"}},
	}
	notifier := NewStageNotifier(store, nil)

	// Only on_failure configured, but step completed.
	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`{"on_failure":true}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepCompleted)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Empty(t, store.
		deliveries)
}

func TestStageNotification_InvalidJSON(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{{ID: "ch-1"}},
	}
	notifier := NewStageNotifier(store, nil)

	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`not valid json`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	// Should not panic.
	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepCompleted)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Empty(t, store.
		deliveries)
}

func TestStageNotification_InvalidBoolField(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{{ID: "ch-1"}},
	}
	notifier := NewStageNotifier(store, nil)

	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`{"on_complete":"true"}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepCompleted)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Equal(t, 0, store.listCalls)
	require.Empty(t, store.deliveries)
}

func TestStageNotification_NonTerminalStatusSkipsInvalidConfig(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{{ID: "ch-1"}},
	}
	notifier := NewStageNotifier(store, slog.New(slog.NewTextHandler(&logBuf, nil)))

	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`not valid json`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepRunning)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Equal(t, 0, store.listCalls)
	require.Empty(t, store.
		deliveries)
	require.Equal(t, 0, logBuf.
		Len())
}

func TestStageNotification_NilStep(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{}
	notifier := NewStageNotifier(store, nil)

	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	// Should not panic.
	notifier.NotifyStepTransition(context.Background(), nil, stepRun, wfRun, domain.StepCompleted)
}

func TestStageNotification_OnSkipped(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{{ID: "ch-1"}},
	}
	notifier := NewStageNotifier(store, nil)

	step := &domain.PipelineStep{
		StepRef:            "optional",
		StageNotifications: json.RawMessage(`{"on_skipped":true}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepSkipped)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Len(t, store.
		deliveries,
		1)
	assert.Equal(t,
		"step.skipped",
		store.deliveries[0].EventType,
	)
}

func TestStageNotification_PayloadContent(t *testing.T) {
	t.Parallel()
	store := &mockStageNotifierStore{
		channels: []domain.NotificationChannel{{ID: "ch-1"}},
	}
	notifier := NewStageNotifier(store, nil)

	step := &domain.PipelineStep{
		StepRef:            "process",
		StageNotifications: json.RawMessage(`{"on_complete":true}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-42"}
	wfRun := &domain.PipelineRun{ID: "wfr-99", PipelineID: "wf-7", ProjectID: "proj-1"}

	notifier.NotifyStepTransition(context.Background(), step, stepRun, wfRun, domain.StepCompleted)

	store.mu.Lock()
	defer store.mu.Unlock()
	require.Len(t, store.
		deliveries,
		1)

	var payload map[string]any
	require.NoError(
		t, json.Unmarshal(store.deliveries[0].Payload,
			&payload))
	assert.Equal(t,
		"wf-7", payload["pipeline_id"])
	assert.Equal(t,
		"wfr-99", payload["pipeline_run_id"])
	assert.Equal(t,
		"process",
		payload["step_ref"])
	assert.Equal(t,
		"sr-42", payload["step_run_id"])
	assert.Equal(t,
		"completed",
		payload["status"])
}

func BenchmarkStageNotification_NonTerminal(b *testing.B) {
	store := &mockStageNotifierStore{}
	notifier := NewStageNotifier(store, slog.New(slog.DiscardHandler))
	step := &domain.PipelineStep{
		StepRef: "charge",
		StageNotifications: json.RawMessage(`{
			"on_complete": true,
			"on_failure": true,
			"on_skipped": true
		}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", PipelineID: "wf-1", ProjectID: "proj-1"}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		notifier.NotifyStepTransition(ctx, step, stepRun, wfRun, domain.StepRunning)
	}
}

func BenchmarkStageNotification_CompletedNoChannels(b *testing.B) {
	store := &mockStageNotifierStore{}
	notifier := NewStageNotifier(store, slog.New(slog.DiscardHandler))
	step := &domain.PipelineStep{
		StepRef:            "charge",
		StageNotifications: json.RawMessage(`{"on_complete": true}`),
	}
	stepRun := &domain.PipelineStepRun{ID: "sr-1"}
	wfRun := &domain.PipelineRun{ID: "wfr-1", PipelineID: "wf-1", ProjectID: "proj-1"}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		notifier.NotifyStepTransition(ctx, step, stepRun, wfRun, domain.StepCompleted)
	}
}

func TestMarshalStageNotificationPayload(t *testing.T) {
	t.Parallel()

	triggeredAt := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	payload, err := marshalStageNotificationPayload("wf-1", "wfr-1", "charge", "sr-1", "completed", triggeredAt)
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, json.Unmarshal(payload, &got))
	assert.Equal(t, "wf-1", got["pipeline_id"])
	assert.Equal(t, "wfr-1", got["pipeline_run_id"])
	assert.Equal(t, "charge", got["step_ref"])
	assert.Equal(t, "sr-1", got["step_run_id"])
	assert.Equal(t, "completed", got["status"])
	assert.Equal(t, triggeredAt.Format(time.RFC3339), got["triggered_at"])
}

func TestMarshalStageNotificationPayloadEscapesFields(t *testing.T) {
	t.Parallel()

	triggeredAt := time.Date(2026, 6, 7, 12, 0, 0, 0, time.FixedZone("offset", -3*60*60))
	payload, err := marshalStageNotificationPayload(
		"wf-\"1",
		"wfr-\\1",
		"charge\n<&>",
		"sr-1",
		"completed",
		triggeredAt,
	)
	require.NoError(t, err)
	require.JSONEq(t, `{"pipeline_id":"wf-\"1","pipeline_run_id":"wfr-\\1","step_ref":"charge\n<&>","step_run_id":"sr-1","status":"completed","triggered_at":"2026-06-07T12:00:00-03:00"}`, string(payload))
}

func BenchmarkMarshalStageNotificationPayload(b *testing.B) {
	triggeredAt := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		payload, err := marshalStageNotificationPayload("wf-1", "wfr-1", "charge", "sr-1", "completed", triggeredAt)
		if err != nil {
			b.Fatal(err)
		}
		if len(payload) == 0 {
			b.Fatal("marshalStageNotificationPayload() returned empty payload")
		}
	}
}
