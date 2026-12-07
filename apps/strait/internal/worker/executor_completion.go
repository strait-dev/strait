package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// completionStore is what writing a finished run needs from the database.
type completionStore interface {
	runMover
	ListWebhookSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error)
}

var _ completionStore = (*store.Queries)(nil)

// completeRunWithWebhook finishes a running run. The move, its webhook deliveries and the
// endpoint circuit it closes commit together, in a batch with the runs that finish at about the
// same time. Without a database pool it falls back to a plain status update with no deliveries.
func (e *Executor) completeRunWithWebhook(ctx context.Context, run *domain.JobRun, job *domain.Job, to domain.RunStateName, fields map[string]any) error {
	completion := newTerminalRunCompletion(run, job, to, fields)
	crashpoint.Hit(crashpoint.WorkerBeforeComplete)
	err := e.retryTerminalCompletion(ctx, run, job, func(ctx context.Context) error {
		return e.completeRunWithWebhookOnce(ctx, run, job, completion)
	})
	if err == nil {
		crashpoint.Hit(crashpoint.WorkerAfterComplete)
	}
	return err
}

func (e *Executor) completeRunWithWebhookOnce(ctx context.Context, run *domain.JobRun, job *domain.Job, completion terminalRunCompletion) error {
	if e.completions == nil {
		if completion.enqueueWebhook {
			e.logger.Warn("txPool not configured, webhook delivery skipped for completed run",
				"run_id", run.ID, "job_id", job.ID, "webhook_url", httputil.RedactURLForLog(job.WebhookURL))
		}
		return e.store.UpdateRunStatus(ctx, run.ID, completion.from, completion.to, completion.fields)
	}

	deliveries, err := e.terminalDeliveries(ctx, job, completion)
	if err != nil {
		return err
	}
	move := store.RunMove{
		RunID:      run.ID,
		From:       completion.from,
		To:         completion.to,
		Fields:     completion.fields,
		Claim:      store.RunClaim(ctx, run.ID),
		Deliveries: deliveries,
	}
	endpointKey := dispatch.EndpointKey(job.ProjectID, job.EndpointURL)
	if completion.recordEndpointSuccess && e.shouldRecordCircuitSuccess(endpointKey, time.Now()) {
		move.ClosedCircuit = endpointKey
	}
	err = e.completions.submit(ctx, move)
	if err != nil && move.ClosedCircuit != "" {
		e.clearCircuitSuccessSample(endpointKey)
	}
	return err
}

// terminalDeliveries returns the webhook deliveries the finished run owes: the job's own webhook
// and one per subscription of its project that asks for the event.
func (e *Executor) terminalDeliveries(ctx context.Context, job *domain.Job, completion terminalRunCompletion) ([]store.RunDelivery, error) {
	var deliveries []store.RunDelivery
	if completion.enqueueWebhook {
		delivery, err := store.NewRunWebhookDelivery(job, completion.webhookRun, e.webhookMaxRetry)
		if err != nil {
			return nil, fmt.Errorf("build run webhook delivery: %w", err)
		}
		deliveries = append(deliveries, delivery)
	}
	eventType, ok := runWebhookEventType(completion.to)
	if !ok || completion.webhookRun.ProjectID == "" {
		return deliveries, nil
	}
	subs, err := e.listRunWebhookSubscriptions(ctx, completion.webhookRun.ProjectID)
	if err != nil {
		return nil, fmt.Errorf("list run webhook subscriptions: %w", err)
	}
	subscribed, err := buildRunSubscriptionWebhookDeliveries(
		completion.webhookRun,
		eventType,
		subs,
		e.webhookMaxRetry,
		time.Now(),
	)
	if err != nil {
		return nil, err
	}
	for _, delivery := range subscribed {
		deliveries = append(deliveries, store.RunDelivery{Delivery: *delivery})
	}
	return deliveries, nil
}

func buildRunSubscriptionWebhookDeliveries(
	run *domain.JobRun,
	eventType string,
	subs []domain.WebhookSubscription,
	maxRetry int,
	now time.Time,
) ([]*domain.WebhookDelivery, error) {
	payload, err := runSubscriptionWebhookPayload(run, eventType)
	if err != nil {
		return nil, err
	}
	nextRetryAt := runSubscriptionWebhookNextRetryAt(now)
	deliveries := make([]*domain.WebhookDelivery, 0, len(subs))
	for _, sub := range subs {
		if !sub.Active || !matchesRunSubscriptionEvent(sub.EventTypes, eventType) {
			continue
		}
		retryAt := nextRetryAt
		delivery := &domain.WebhookDelivery{
			SubscriptionID: sub.ID,
			RunID:          run.ID,
			JobID:          run.JobID,
			ProjectID:      sub.ProjectID,
			WebhookURL:     sub.WebhookURL,
			RetryPolicy:    domain.WebhookRetryPolicyExponential,
			Status:         domain.WebhookStatusPending,
			Attempts:       0,
			MaxAttempts:    maxRetry,
			NextRetryAt:    &retryAt,
			Payload:        payload,
		}
		deliveries = append(deliveries, delivery)
	}
	return deliveries, nil
}

func runSubscriptionWebhookNextRetryAt(now time.Time) time.Time {
	return now.Add(-time.Second)
}

func (e *Executor) listRunWebhookSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error) {
	cacheKey := runWebhookSubscriptionsCacheKey(projectID)
	return e.webhookSubscriptionsCache.Load(ctx, cacheKey, func(loadCtx context.Context) ([]domain.WebhookSubscription, error) {
		return e.completionStore.ListWebhookSubscriptions(loadCtx, projectID)
	})
}

func runWebhookSubscriptionsCacheKey(projectID string) string {
	return "webhook_subscriptions:" + projectID
}

func cloneWebhookSubscriptions(subs []domain.WebhookSubscription) []domain.WebhookSubscription {
	if subs == nil {
		return nil
	}
	out := make([]domain.WebhookSubscription, len(subs))
	for i := range subs {
		out[i] = subs[i]
		out[i].EventTypes = append([]string(nil), subs[i].EventTypes...)
	}
	return out
}

func runWebhookEventType(status domain.RunStateName) (string, bool) {
	switch status {
	case domain.RunStateCompleted:
		return domain.WebhookEventRunCompleted, true
	case domain.RunStateFailed, domain.RunStateDeadLetter:
		return domain.WebhookEventRunFailed, true
	case domain.RunStateTimedOut:
		return domain.WebhookEventRunTimedOut, true
	case domain.RunStateCanceled, domain.RunStateExpired:
		return domain.WebhookEventRunCanceled, true
	default:
		return "", false
	}
}

func matchesRunSubscriptionEvent(types []string, eventType string) bool {
	for _, t := range types {
		if t == eventType || t == "*" {
			return true
		}
	}
	return false
}

func runSubscriptionWebhookPayload(run *domain.JobRun, eventType string) (json.RawMessage, error) {
	payload, err := json.Marshal(map[string]any{
		"type":       eventType,
		"run_id":     run.ID,
		"job_id":     run.JobID,
		"project_id": run.ProjectID,
		"status":     string(run.Status),
		"attempt":    run.Attempt,
		"result":     run.Result,
		"error":      run.Error,
		"timestamp":  time.Now().UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal run subscription webhook payload: %w", err)
	}
	return payload, nil
}

func (e *Executor) retryTerminalCompletion(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	fn func(context.Context) error,
) error {
	err := fn(ctx)
	if err == nil || !isRetryableTerminalCompletionError(err) {
		return err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("terminal run persistence retry stopped: %w: %w", ctxErr, err)
	}

	timeout := e.terminalRetryTimeout
	if timeout == 0 {
		timeout = defaultTerminalRetryTimeout
	}
	if timeout < 0 {
		return err
	}
	retryCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	backoff := e.terminalRetryInitial
	if backoff <= 0 {
		backoff = defaultTerminalRetryInitial
	}
	maxBackoff := e.terminalRetryMax
	if maxBackoff <= 0 {
		maxBackoff = defaultTerminalRetryMax
	}
	if maxBackoff < backoff {
		maxBackoff = backoff
	}

	attempt := 1
	for {
		e.logger.Warn(
			"retrying terminal run persistence after transient database failure",
			"run_id", run.ID,
			"job_id", job.ID,
			"attempt", attempt,
			"backoff", backoff,
			"error", err,
		)
		timer := time.NewTimer(backoff)
		select {
		case <-retryCtx.Done():
			timer.Stop()
			return fmt.Errorf("terminal run persistence retry exhausted: %w: %w", retryCtx.Err(), err)
		case <-timer.C:
		}

		err = fn(retryCtx)
		if err == nil {
			return nil
		}
		if retryCtx.Err() != nil || !isRetryableTerminalCompletionError(err) {
			return err
		}
		attempt++
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func isRetryableTerminalCompletionError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	return isRetryablePostgresError(err)
}

type terminalRunCompletion struct {
	from                  domain.RunStateName
	to                    domain.RunStateName
	fields                map[string]any
	webhookRun            *domain.JobRun
	recordEndpointSuccess bool
	enqueueWebhook        bool
}

func newTerminalRunCompletion(run *domain.JobRun, job *domain.Job, to domain.RunStateName, fields map[string]any) terminalRunCompletion {
	return terminalRunCompletion{
		from:                  domain.RunStateRunning,
		to:                    to,
		fields:                fields,
		webhookRun:            runForTerminalWebhook(run, to, fields),
		recordEndpointSuccess: to == domain.RunStateCompleted && job.EndpointURL != "",
		enqueueWebhook:        job.WebhookURL != "",
	}
}

func runForTerminalWebhook(run *domain.JobRun, status domain.RunStateName, fields map[string]any) *domain.JobRun {
	webhookRun := *run
	webhookRun.Status = status
	if result, ok := fields["result"].(json.RawMessage); ok {
		webhookRun.Result = result
	}
	if errMsg, ok := fields["error"].(string); ok {
		webhookRun.Error = errMsg
	}
	if reason, ok := fields["failure_reason"].(domain.FailureReason); ok {
		webhookRun.FailureReason = reason
	}
	if finishedAt, ok := fields["finished_at"].(time.Time); ok {
		webhookRun.FinishedAt = &finishedAt
	}
	return &webhookRun
}
