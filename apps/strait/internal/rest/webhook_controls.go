package rest

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/record"
	"strait/internal/store"
)

// What decides whether deliveries leave: the pause of every delivery, which an operator holds, and
// the review of new webhook URLs, which a project admin holds.

// DeliveryPauseResponse says whether deliveries to customers are paused.
type DeliveryPauseResponse struct {
	Paused   bool       `json:"paused"`
	PausedAt *time.Time `json:"paused_at,omitempty"`
	PausedBy string     `json:"paused_by,omitempty"`
	Reason   string     `json:"reason,omitempty"`
}

// DeliveryPauseOutput is the answer of the delivery pause routes.
type DeliveryPauseOutput struct {
	Body DeliveryPauseResponse
}

// PauseDeliveriesInput pauses every delivery.
type PauseDeliveriesInput struct {
	Body struct {
		Reason string `json:"reason" minLength:"1" maxLength:"500" doc:"Why deliveries are paused. The Record keeps it." example:"Endpoint incident"`
	}
}

const maxPauseReasonLength = 500

// errUnchanged rolls back a change that found the setting as asked, so it leaves no Record entry.
var errUnchanged = errors.New("unchanged")

// requireOperator admits the internal secret when it names no project. The pause spans every project,
// so its Record entries belong to the platform's chain and not to the chain of one project.
func (s *Server) requireOperator(ctx context.Context) error {
	if err := s.requireAdmin(ctx); err != nil {
		return err
	}
	if projectIDFromContext(ctx) != "" {
		return huma.Error400BadRequest("the delivery pause covers every project: send no X-Project-Id")
	}
	return nil
}

func (s *Server) handleGetDeliveryPause(ctx context.Context, _ *struct{}) (*DeliveryPauseOutput, error) {
	if err := s.requireOperator(ctx); err != nil {
		return nil, err
	}
	pause, err := s.deliveryControlStore().GetDeliveryPause(ctx)
	if err != nil {
		return nil, internalError("failed to read the delivery pause", err)
	}
	if pause == nil {
		return &DeliveryPauseOutput{}, nil
	}
	return &DeliveryPauseOutput{Body: DeliveryPauseResponse{
		Paused: true, PausedAt: &pause.PausedAt, PausedBy: pause.PausedBy, Reason: pause.Reason,
	}}, nil
}

func (s *Server) handlePauseDeliveries(ctx context.Context, input *PauseDeliveriesInput) (*DeliveryPauseOutput, error) {
	if err := s.requireOperator(ctx); err != nil {
		return nil, err
	}
	reason := strings.TrimSpace(input.Body.Reason)
	if reason == "" || len(reason) > maxPauseReasonLength {
		return nil, huma.Error400BadRequest("reason is required and has at most 500 characters")
	}
	err := s.recordedChange(ctx, domain.AuditActionDeliveriesPaused, "delivery_pause", "", map[string]any{fieldReason: reason},
		func(tx APIStore) (bool, error) { return tx.PauseDeliveries(ctx, controlActor(ctx), reason) })
	if err != nil {
		return nil, internalError("failed to pause deliveries", err)
	}
	return s.handleGetDeliveryPause(ctx, nil)
}

func (s *Server) handleResumeDeliveries(ctx context.Context, _ *struct{}) (*DeliveryPauseOutput, error) {
	if err := s.requireOperator(ctx); err != nil {
		return nil, err
	}
	err := s.recordedChange(ctx, domain.AuditActionDeliveriesResumed, "delivery_pause", "", nil,
		func(tx APIStore) (bool, error) { return tx.ResumeDeliveries(ctx) })
	if err != nil {
		return nil, internalError("failed to resume deliveries", err)
	}
	return &DeliveryPauseOutput{}, nil
}

// WebhookURLReviewResponse is the review setting of the project.
type WebhookURLReviewResponse struct {
	Enabled   bool       `json:"enabled"`
	EnabledAt *time.Time `json:"enabled_at,omitempty"`
	EnabledBy string     `json:"enabled_by,omitempty"`
}

// WaitingWebhookURLResponse is one URL that waits for an approval.
type WaitingWebhookURLResponse struct {
	ID               string    `json:"id" doc:"Names the URL in the approval. It is the SHA-256 of the whole URL, in hexadecimal."`
	WebhookURL       string    `json:"webhook_url" doc:"Scheme and host only: the path of a webhook URL can hold a secret."`
	Deliveries       int64     `json:"deliveries"`
	OldestAt         time.Time `json:"oldest_at"`
	OldestDeliveryID string    `json:"oldest_delivery_id"`
}

// WebhookURLReviewOutput is the answer of the review routes.
type WebhookURLReviewOutput struct {
	Body WebhookURLReviewResponse
}

// ListURLReviewsOutput is the URLs that nobody has approved and that have deliveries waiting.
type ListURLReviewsOutput struct {
	Body Page[WaitingWebhookURLResponse]
}

// SetWebhookURLReviewInput turns the review on or off.
type SetWebhookURLReviewInput struct {
	Body struct {
		Enabled bool `json:"enabled" doc:"True holds the deliveries to a new URL until it is approved. False lets every waiting delivery go."`
	}
}

// ApproveWebhookURLInput names the URL to approve.
type ApproveWebhookURLInput struct {
	ID string `path:"url_review_id" doc:"The id of the waiting URL."`
}

// ApproveWebhookURLResponse is an approved URL.
type ApproveWebhookURLResponse struct {
	ID         string    `json:"id"`
	WebhookURL string    `json:"webhook_url" doc:"Scheme and host only."`
	ApprovedAt time.Time `json:"approved_at"`
}

// ApproveWebhookURLOutput is the answer of an approval.
type ApproveWebhookURLOutput struct {
	Body ApproveWebhookURLResponse
}

func (s *Server) handleGetWebhookURLReview(ctx context.Context, _ *struct{}) (*WebhookURLReviewOutput, error) {
	scope, err := webhookReviewScope(ctx)
	if err != nil {
		return nil, err
	}
	return s.webhookURLReview(ctx, scope)
}

func (s *Server) webhookURLReview(ctx context.Context, scope store.ProjectScope) (*WebhookURLReviewOutput, error) {
	review, err := s.deliveryControlStore().GetWebhookURLReview(ctx, scope)
	if err != nil {
		return nil, internalError("failed to read the webhook URL review", err)
	}
	out := &WebhookURLReviewOutput{Body: WebhookURLReviewResponse{Enabled: review.Enabled}}
	if review.Enabled {
		out.Body.EnabledAt, out.Body.EnabledBy = &review.EnabledAt, review.EnabledBy
	}
	return out, nil
}

func (s *Server) handleListURLReviews(ctx context.Context, _ *struct{}) (*ListURLReviewsOutput, error) {
	scope, err := webhookReviewScope(ctx)
	if err != nil {
		return nil, err
	}
	review, err := s.deliveryControlStore().GetWebhookURLReview(ctx, scope)
	if err != nil {
		return nil, internalError("failed to list the webhook URLs that wait for a review", err)
	}
	return &ListURLReviewsOutput{Body: wholeList(lo.Map(review.Waiting, func(url domain.WaitingWebhookURL, _ int) WaitingWebhookURLResponse {
		return WaitingWebhookURLResponse{
			ID: url.ID, WebhookURL: httputil.RedactURLForLog(url.WebhookURL),
			Deliveries: url.Deliveries, OldestAt: url.OldestAt, OldestDeliveryID: url.OldestDeliveryID,
		}
	}))}, nil
}

func (s *Server) handleSetWebhookURLReview(ctx context.Context, input *SetWebhookURLReviewInput) (*WebhookURLReviewOutput, error) {
	scope, err := webhookReviewScope(ctx)
	if err != nil {
		return nil, err
	}
	err = s.recordedChange(ctx, domain.AuditActionWebhookURLReviewUpdated, "webhook_url_review", projectIDFromContext(ctx),
		map[string]any{"enabled": input.Body.Enabled},
		func(tx APIStore) (bool, error) {
			return tx.SetWebhookURLReview(ctx, scope, input.Body.Enabled, controlActor(ctx))
		})
	if err != nil {
		return nil, webhookReviewError(err, "failed to change the webhook URL review")
	}
	return s.webhookURLReview(ctx, scope)
}

func (s *Server) handleApproveWebhookURL(ctx context.Context, input *ApproveWebhookURLInput) (*ApproveWebhookURLOutput, error) {
	scope, err := webhookReviewScope(ctx)
	if err != nil {
		return nil, err
	}
	var approved domain.ApprovedWebhookURL
	details := map[string]any{}
	err = s.recordedChange(ctx, domain.AuditActionWebhookURLApproved, "webhook_url", input.ID, details,
		func(tx APIStore) (bool, error) {
			found, err := tx.ApproveWebhookURL(ctx, scope, input.ID, controlActor(ctx))
			if err != nil {
				return false, err
			}
			approved = *found
			details[fieldURLHost] = urlHost(approved.WebhookURL)
			return true, nil
		})
	if err != nil {
		return nil, webhookReviewError(err, "failed to approve the webhook URL")
	}
	return &ApproveWebhookURLOutput{Body: ApproveWebhookURLResponse{
		ID: approved.ID, WebhookURL: httputil.RedactURLForLog(approved.WebhookURL), ApprovedAt: approved.ApprovedAt,
	}}, nil
}

// webhookReviewScope is the project of the caller. A key bound to one environment is refused, because
// the review covers the whole project.
func webhookReviewScope(ctx context.Context) (store.ProjectScope, error) {
	if environmentIDFromContext(ctx) != "" {
		return store.ProjectScope{}, huma.Error403Forbidden("the webhook URL review requires a project-wide key")
	}
	return requestProjectScope(projectIDFromContext(ctx))
}

func webhookReviewError(err error, message string) error {
	switch {
	case errors.Is(err, store.ErrWebhookURLNotWaiting):
		return huma.Error404NotFound("no delivery waits for this URL")
	case errors.Is(err, store.ErrProjectDeleted):
		return huma.Error404NotFound(messageProjectNotFound)
	default:
		return internalError(message, err)
	}
}

// recordedChange runs change and writes its Record entry in one transaction. details may be filled by
// change. A change that reports false found nothing to do and leaves no entry.
func (s *Server) recordedChange(ctx context.Context, action, resourceType, resourceID string, details map[string]any, change func(tx APIStore) (bool, error)) error {
	err := s.runInTx(ctx, func(tx APIStore) error {
		changed, err := change(tx)
		if err != nil {
			return err
		}
		if !changed {
			return errUnchanged
		}
		entry, err := s.buildAuditEvent(ctx, action, resourceType, resourceID, details)
		if err != nil {
			return err
		}
		if entry == nil {
			return errors.New("the change has no record entry")
		}
		return record.Append(ctx, tx, entry)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// controlActor names who made the change.
func controlActor(ctx context.Context) string {
	return lo.CoalesceOrEmpty(actorFromContext(ctx), wordInternal)
}
