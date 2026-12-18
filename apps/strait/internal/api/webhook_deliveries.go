package api

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

type ListWebhookDeliveriesInput struct {
	Status string `query:"status"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

type ListWebhookDeliveriesOutput struct {
	Body PaginatedResponse
}

func (s *Server) handleListWebhookDeliveries(ctx context.Context, input *ListWebhookDeliveriesInput) (*ListWebhookDeliveriesOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	status := input.Status
	if status != "" && !slices.Contains(domain.WebhookStatuses(), status) {
		return nil, huma.Error400BadRequest("status is invalid")
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	var deliveries []domain.WebhookDelivery
	if environmentIDFromContext(ctx) != "" {
		deliveries, err = s.listWebhookDeliveriesForEnvironment(ctx, scope, status, limit+1, cursor)
	} else {
		deliveries, err = s.webhookDeliveryStore().ListWebhookDeliveriesScoped(ctx, scope, status, limit+1, cursor)
	}
	if err != nil {
		return nil, internalError("failed to list webhook deliveries", err)
	}
	deliveries = sanitizeWebhookDeliveryResponses(deliveries)
	return &ListWebhookDeliveriesOutput{Body: paginatedResult(deliveries, limit, func(d domain.WebhookDelivery) string {
		return rowCursor(d.CreatedAt, d.ID)
	})}, nil
}

// minDeliveryFetch keeps a small page from fetching one row at a time.
const minDeliveryFetch = 25

func (s *Server) listWebhookDeliveriesForEnvironment(ctx context.Context, scope store.TenantScope, status string, limit int, cursor *domain.PageCursor) ([]domain.WebhookDelivery, error) {
	if limit <= 0 {
		return nil, nil
	}

	deliveries := make([]domain.WebhookDelivery, 0, limit)
	fetchLimit := max(limit, minDeliveryFetch)
	nextCursor := cursor
	for len(deliveries) < limit {
		batch, err := s.webhookDeliveryStore().ListWebhookDeliveriesScoped(ctx, scope, status, fetchLimit, nextCursor)
		if err != nil {
			return nil, err
		}
		if len(batch) == 0 {
			break
		}
		deliveries, err = s.appendReadableDeliveries(ctx, deliveries, batch, limit)
		if err != nil {
			return nil, err
		}
		last := batch[len(batch)-1]
		nextCursor = new(domain.NewPageCursor(last.CreatedAt, last.ID))
		if len(batch) < fetchLimit {
			break
		}
	}
	return deliveries, nil
}

// appendReadableDeliveries adds the deliveries of batch the caller may read, up
// to limit in all.
func (s *Server) appendReadableDeliveries(ctx context.Context, deliveries, batch []domain.WebhookDelivery, limit int) ([]domain.WebhookDelivery, error) {
	for i := range batch {
		delivery := batch[i]
		if accessErr := s.verifyDeliveryProjectAccess(ctx, &delivery); accessErr != nil {
			if errors.Is(accessErr, errProjectMismatch) || errors.Is(accessErr, errEnvironmentMismatch) {
				continue
			}
			return nil, accessErr
		}
		deliveries = append(deliveries, delivery)
		if len(deliveries) >= limit {
			break
		}
	}
	return deliveries, nil
}

type GetWebhookDeliveryInput struct {
	ID string `path:"id"`
}

type GetWebhookDeliveryOutput struct {
	Body *domain.WebhookDelivery
}

func (s *Server) handleGetWebhookDelivery(ctx context.Context, input *GetWebhookDeliveryInput) (*GetWebhookDeliveryOutput, error) {
	deliveryID := input.ID
	if deliveryID == "" {
		return nil, huma.Error400BadRequest("delivery ID is required")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	delivery, err := s.webhookDeliveryStore().GetWebhookDeliveryScoped(ctx, scope, deliveryID)
	if err != nil {
		return nil, lookupError(err, store.ErrWebhookDeliveryNotFound, "delivery not found", "failed to get delivery")
	}
	if delivery == nil {
		return nil, huma.Error404NotFound("delivery not found")
	}
	if err := s.verifyDeliveryProjectAccess(ctx, delivery); err != nil {
		return nil, deliveryAccessError(err)
	}
	return &GetWebhookDeliveryOutput{Body: sanitizeWebhookDeliveryResponsePtr(delivery)}, nil
}

type RetryWebhookDeliveryInput struct {
	DeliveryID string `path:"deliveryID"`
	ID         string `path:"id"`
}

type RetryWebhookDeliveryOutput struct {
	Body *domain.WebhookDelivery
}

func (s *Server) handleRetryWebhookDelivery(ctx context.Context, input *RetryWebhookDeliveryInput) (*RetryWebhookDeliveryOutput, error) {
	deliveryID := input.DeliveryID
	if deliveryID == "" {
		deliveryID = input.ID
	}
	if deliveryID == "" {
		return nil, huma.Error400BadRequest("delivery ID is required")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	d, err := s.webhookDeliveryStore().GetWebhookDeliveryScoped(ctx, scope, deliveryID)
	if err != nil {
		return nil, lookupError(err, store.ErrWebhookDeliveryNotFound, "delivery not found", "failed to get delivery")
	}
	if d == nil {
		return nil, huma.Error404NotFound("delivery not found")
	}
	if err := s.verifyDeliveryProjectAccess(ctx, d); err != nil {
		return nil, deliveryAccessError(err)
	}
	if !isRetriableWebhookDeliveryStatus(d.Status) {
		return nil, huma.Error409Conflict("only failed or dead deliveries can be retried")
	}
	retried, err := s.webhookDeliveryStore().RetryWebhookDeliveryScoped(ctx, scope, deliveryID)
	if err != nil {
		if errors.Is(err, store.ErrWebhookDeliveryNotRetriable) {
			return nil, huma.Error409Conflict("only failed or dead deliveries can be retried")
		}
		if errors.Is(err, store.ErrWebhookDeliveryUnsubscribed) {
			return nil, huma.Error409Conflict(deliveryUnsubscribed)
		}
		return nil, lookupError(err, store.ErrWebhookDeliveryNotFound, "delivery not found", "failed to retry delivery")
	}
	s.emitAuditEvent(ctx, domain.AuditActionWebhookDeliveryRetried, "webhook_delivery", deliveryID, map[string]any{
		fieldSubscriptionID: d.SubscriptionID,
		fieldPreviousStatus: d.Status,
	})
	return &RetryWebhookDeliveryOutput{Body: sanitizeWebhookDeliveryResponsePtr(retried)}, nil
}

// deliveryUnsubscribed refuses to send a delivery again when the secret that signed it is gone.
const deliveryUnsubscribed = "the webhook subscription of this delivery is deleted"

func sanitizeWebhookDeliveryResponses(deliveries []domain.WebhookDelivery) []domain.WebhookDelivery {
	for i := range deliveries {
		deliveries[i] = sanitizeWebhookDeliveryResponse(deliveries[i])
	}
	return deliveries
}

func sanitizeWebhookDeliveryResponsePtr(delivery *domain.WebhookDelivery) *domain.WebhookDelivery {
	if delivery == nil {
		return nil
	}
	sanitized := sanitizeWebhookDeliveryResponse(*delivery)
	return &sanitized
}

func sanitizeWebhookDeliveryResponse(delivery domain.WebhookDelivery) domain.WebhookDelivery {
	delivery.WebhookURL = httputil.RedactURLForLog(delivery.WebhookURL)
	return delivery
}

func isRetriableWebhookDeliveryStatus(status string) bool {
	switch status {
	case domain.WebhookStatusFailed, domain.WebhookStatusDead:
		return true
	default:
		return false
	}
}

// verifyDeliveryProjectAccess checks that the webhook delivery belongs to the
// caller's project by looking up the associated job. Returns nil if there is no
// project in context (internal caller) or the delivery has no job (e.g. event
// trigger delivery), which a bound key is refused. Returns errProjectMismatch
// when the job belongs to a different project.
//
// The environment is the delivery's own, which the scoped read has applied: a
// delivery about a run keeps the run's environment when the job moves.
func (s *Server) verifyDeliveryProjectAccess(ctx context.Context, d *domain.WebhookDelivery) error {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil // internal caller without project context
	}
	if d.JobID == "" {
		if environmentIDFromContext(ctx) != "" {
			return errEnvironmentMismatch
		}
		if d.ProjectID != "" && d.ProjectID != projectID {
			return errProjectMismatch
		}
		return nil // no job association to verify
	}
	job, err := s.projectJob(ctx, d.JobID)
	if errors.Is(err, store.ErrJobNotFound) {
		return errProjectMismatch
	}
	if err != nil {
		return fmt.Errorf("get delivery job: %w", err)
	}
	if job == nil {
		return errProjectMismatch
	}
	return requireProjectMatch(ctx, job.ProjectID)
}

// deliveryAccessError answers a refusal of verifyDeliveryProjectAccess. A
// delivery of another tenant looks like one that does not exist.
func deliveryAccessError(err error) error {
	if errors.Is(err, errProjectMismatch) || errors.Is(err, errEnvironmentMismatch) {
		return huma.Error404NotFound("delivery not found")
	}
	return internalError("failed to check delivery access", err)
}
