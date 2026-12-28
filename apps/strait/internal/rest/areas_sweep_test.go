package rest

import (
	"context"
	"reflect"
	"time"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// The stores of the areas, answered by the sweep store as it answers APIStore.
var (
	_ scheduleStore                  = (*secSweepStore)(nil)
	_ workflowStore                  = (*secSweepStore)(nil)
	_ storedEventStore               = (*secSweepStore)(nil)
	_ eventTriggerStore              = (*secSweepStore)(nil)
	_ webhookSubscriptionChangeStore = (*secSweepStore)(nil)
	_ projectWebhookSecretStore      = (*secSweepStore)(nil)
	_ workerSigningSecretStore       = (*secSweepStore)(nil)
	_ singleReadStore                = (*secSweepStore)(nil)
	_ projectNameStore               = (*secSweepStore)(nil)
)

// sweepError answers a store call that returns only an error.
func sweepError(s *secSweepStore, name string, args ...any) error {
	err, _ := reflect.TypeAssert[error](sweepCall(s, name, reflect.TypeFor[func() error](), args)[0])
	return err
}

// sweepAnswer answers a store call that returns a value and an error.
func sweepAnswer[T any](s *secSweepStore, name string, args ...any) (T, error) {
	out := sweepCall(s, name, reflect.TypeFor[func() (T, error)](), args)
	answer, _ := reflect.TypeAssert[T](out[0])
	err, _ := reflect.TypeAssert[error](out[1])
	return answer, err
}

func sweepCall(s *secSweepStore, name string, ft reflect.Type, args []any) []reflect.Value {
	values := make([]reflect.Value, len(args))
	for i, arg := range args {
		values[i] = reflect.ValueOf(arg)
	}
	return s.answer(name, ft, values)
}

func (s *secSweepStore) CreateSchedule(_ context.Context, scope store.TenantScope, schedule *domain.Schedule) error {
	return sweepError(s, "CreateSchedule", scope, schedule)
}

func (s *secSweepStore) GetSchedule(_ context.Context, scope store.TenantScope, id string) (*domain.Schedule, error) {
	return sweepAnswer[*domain.Schedule](s, "GetSchedule", scope, id)
}

func (s *secSweepStore) ListSchedules(_ context.Context, scope store.TenantScope, filter store.ScheduleFilter, limit int, _ *domain.PageCursor) ([]domain.Schedule, error) {
	return sweepAnswer[[]domain.Schedule](s, "ListSchedules", scope, filter, limit)
}

func (s *secSweepStore) UpdateSchedule(_ context.Context, scope store.TenantScope, id string, change domain.ScheduleChange) (*domain.Schedule, error) {
	return sweepAnswer[*domain.Schedule](s, "UpdateSchedule", scope, id, change)
}

func (s *secSweepStore) PauseSchedule(_ context.Context, scope store.TenantScope, id, reason string) (*domain.Schedule, error) {
	return sweepAnswer[*domain.Schedule](s, "PauseSchedule", scope, reason, id)
}

func (s *secSweepStore) ResumeSchedule(_ context.Context, scope store.TenantScope, id string) (*domain.Schedule, error) {
	return sweepAnswer[*domain.Schedule](s, "ResumeSchedule", scope, id)
}

func (s *secSweepStore) DeleteSchedule(_ context.Context, scope store.TenantScope, id string) error {
	return sweepError(s, "DeleteSchedule", scope, id)
}

func (s *secSweepStore) GetWorkflow(_ context.Context, scope store.TenantScope, id, _ string) (*domain.Workflow, error) {
	return sweepAnswer[*domain.Workflow](s, "GetWorkflow", scope, id)
}

func (s *secSweepStore) ListWorkflows(_ context.Context, scope store.TenantScope, filter store.WorkflowFilter) ([]domain.Workflow, error) {
	return sweepAnswer[[]domain.Workflow](s, "ListWorkflows", scope, filter.Limit)
}

func (s *secSweepStore) SetWorkflowEnabled(_ context.Context, scope store.TenantScope, id string, _ bool) (*domain.Workflow, bool, error) {
	w, err := sweepAnswer[*domain.Workflow](s, "SetWorkflowEnabled", scope, id)
	return w, true, err
}

func (s *secSweepStore) SetWorkflowArchived(_ context.Context, scope store.TenantScope, id string, _ bool) (*domain.Workflow, bool, error) {
	w, err := sweepAnswer[*domain.Workflow](s, "SetWorkflowArchived", scope, id)
	return w, true, err
}

func (s *secSweepStore) ListWorkflowVersions(ctx context.Context, scope store.TenantScope, id string, limit int, _ *domain.PageCursor) ([]domain.WorkflowVersion, error) {
	if _, err := s.GetWorkflow(ctx, scope, id, ""); err != nil {
		return nil, err
	}
	return sweepAnswer[[]domain.WorkflowVersion](s, "ListWorkflowVersions", scope, id, limit)
}

func (s *secSweepStore) GetWorkflowVersion(_ context.Context, scope store.TenantScope, workflowID, id string) (*domain.WorkflowVersion, error) {
	return sweepAnswer[*domain.WorkflowVersion](s, "GetWorkflowVersion", scope, workflowID, id)
}

func (s *secSweepStore) ListStoredEvents(_ context.Context, scope store.TenantScope, filter store.StoredEventFilter) ([]domain.StoredEvent, error) {
	return sweepAnswer[[]domain.StoredEvent](s, "ListStoredEvents", scope, filter.Limit)
}

func (s *secSweepStore) GetStoredEvent(_ context.Context, scope store.TenantScope, id string) (*domain.StoredEvent, error) {
	return sweepAnswer[*domain.StoredEvent](s, "GetStoredEvent", scope, id)
}

func (s *secSweepStore) ListEventSubscriptions(_ context.Context, scope store.TenantScope, filter store.EventSubscriptionFilter) ([]domain.EventSubscription, error) {
	return sweepAnswer[[]domain.EventSubscription](s, "ListEventSubscriptions", scope, filter)
}

func (s *secSweepStore) LockEventSubscription(_ context.Context, scope store.TenantScope, id string) (*domain.EventSubscription, error) {
	return sweepAnswer[*domain.EventSubscription](s, "LockEventSubscription", scope, id)
}

func (s *secSweepStore) UpdateEventSubscription(_ context.Context, scope store.TenantScope, sub *domain.EventSubscription) (*domain.EventSubscription, error) {
	return sweepAnswer[*domain.EventSubscription](s, "UpdateEventSubscription", scope, sub)
}

func (s *secSweepStore) LockWebhookSubscription(_ context.Context, scope store.ProjectScope, id string) (*domain.WebhookSubscription, error) {
	return sweepAnswer[*domain.WebhookSubscription](s, "LockWebhookSubscription", scope, id)
}

func (s *secSweepStore) ChangeWebhookSubscription(_ context.Context, scope store.ProjectScope, sub *domain.WebhookSubscription) error {
	return sweepError(s, "ChangeWebhookSubscription", scope, sub)
}

func (s *secSweepStore) GetProjectWebhookSecretDates(_ context.Context, scope store.ProjectScope) (store.ProjectWebhookSecretDates, error) {
	return sweepAnswer[store.ProjectWebhookSecretDates](s, "GetProjectWebhookSecretDates", scope)
}

func (s *secSweepStore) RotateProjectWebhookSecret(_ context.Context, scope store.ProjectScope, _ time.Duration) (crypto.Secret, store.ProjectWebhookSecretDates, error) {
	return crypto.NewSecretString("whsec_made_by_the_sweep"), store.ProjectWebhookSecretDates{}, sweepError(s, "RotateProjectWebhookSecret", scope)
}

func (s *secSweepStore) GetWorkerSigningSecretDates(_ context.Context, scope store.TenantScope) (store.WorkerSigningSecretDates, error) {
	return sweepAnswer[store.WorkerSigningSecretDates](s, "GetWorkerSigningSecretDates", scope)
}

func (s *secSweepStore) RotateWorkerSigningSecret(_ context.Context, scope store.TenantScope, _ time.Duration) (crypto.Secret, store.WorkerSigningSecretDates, error) {
	return crypto.NewSecretString("whsec_made_by_the_sweep"), store.WorkerSigningSecretDates{}, sweepError(s, "RotateWorkerSigningSecret", scope)
}

func (s *secSweepStore) DeleteWorkerSigningSecret(_ context.Context, scope store.TenantScope) error {
	return sweepError(s, "DeleteWorkerSigningSecret", scope)
}

func (s *secSweepStore) SetProjectName(_ context.Context, scope store.ProjectScope, name string) (*domain.Project, error) {
	return sweepAnswer[*domain.Project](s, "SetProjectName", scope, name)
}
