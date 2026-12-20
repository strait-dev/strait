package rest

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
	Status         string `query:"status"`
	SubscriptionID string `query:"subscription_id" doc:"Lists only the deliveries to this webhook subscription. One of another project lists nothing."`
	Limit          string `query:"limit"`
	Cursor         string `query:"cursor"`
}

type ListWebhookDeliveriesOutput struct {
	Body Page[WebhookDelivery]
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
	filter := store.WebhookDeliveryFilter{Status: status, SubscriptionID: input.SubscriptionID, Limit: limit + 1, Cursor: cursor}
	var deliveries []domain.WebhookDelivery
	if environmentIDFromContext(ctx) != "" {
		deliveries, err = s.listWebhookDeliveriesForEnvironment(ctx, scope, filter)
	} else {
		deliveries, err = s.webhookDeliveryStore().ListWebhookDeliveriesFiltered(ctx, scope, filter)
	}
	if err != nil {
		return nil, internalError("failed to list webhook deliveries", err)
	}
	deliveries = sanitizeWebhookDeliveryResponses(deliveries)
	return &ListWebhookDeliveriesOutput{Body: paginatedResult(answersOf(deliveries, newWebhookDelivery), limit, func(d WebhookDelivery) string {
		return rowCursor(d.CreatedAt, d.ID)
	})}, nil
}

// minDeliveryFetch keeps a small page from fetching one row at a time.
const minDeliveryFetch = 25

func (s *Server) listWebhookDeliveriesForEnvironment(ctx context.Context, scope store.TenantScope, filter store.WebhookDeliveryFilter) ([]domain.WebhookDelivery, error) {
	limit := filter.Limit
	if limit <= 0 {
		return nil, nil
	}

	deliveries := make([]domain.WebhookDelivery, 0, limit)
	filter.Limit = max(limit, minDeliveryFetch)
	for len(deliveries) < limit {
		batch, err := s.webhookDeliveryStore().ListWebhookDeliveriesFiltered(ctx, scope, filter)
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
		filter.Cursor = new(domain.NewPageCursor(last.CreatedAt, last.ID))
		if len(batch) < filter.Limit {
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
	ID string `path:"webhook_delivery_id"`
}

type GetWebhookDeliveryOutput struct {
	Body *WebhookDelivery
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
	return &GetWebhookDeliveryOutput{Body: newWebhookDelivery(sanitizeWebhookDeliveryResponsePtr(delivery))}, nil
}

// deliveryUnsubscribed refuses to send a delivery again when the secret that signed it is gone.
const deliveryUnsubscribed = "the webhook subscription of this delivery is deleted"

// deliverySubscriptionOff refuses to send a delivery again while its subscription is turned off.
const deliverySubscriptionOff = "the webhook subscription of this delivery is off; turn it on, then replay"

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
