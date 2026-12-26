package rest

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

const resourceWebhookSubscription = "webhook_subscription"

// webhookSubscriptionChangeStore is what the routes of one webhook subscription need of the store.
type webhookSubscriptionChangeStore interface {
	GetWebhookSubscriptionScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WebhookSubscription, error)
	LockWebhookSubscription(ctx context.Context, scope store.ProjectScope, id string) (*domain.WebhookSubscription, error)
	ChangeWebhookSubscription(ctx context.Context, scope store.ProjectScope, sub *domain.WebhookSubscription) error
}

var _ webhookSubscriptionChangeStore = (*store.Queries)(nil)

// webhookSubscriptionsAPI reads and changes one webhook subscription. A subscription gets the events of the whole
// project, so a key bound to one environment is refused.
type webhookSubscriptionsAPI struct{ s *Server }

func (a webhookSubscriptionsAPI) register(t *Table) {
	Add(t, Op[webhookSubscriptionInput, webhookSubscriptionOutput]{
		ID: "get-webhook-subscription", Method: http.MethodGet, Path: pathWebhookSubscription,
		Summary: "Get a webhook subscription", Tag: tagWebhooks,
		Plane: PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWebhooksRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: a.get,
	})

	Add(t, Op[updateWebhookSubscriptionInput, webhookSubscriptionOutput]{
		ID: "update-webhook-subscription", Method: http.MethodPatch, Path: pathWebhookSubscription,
		Summary: "Change a webhook subscription", Tag: tagWebhooks,
		Description: "Changes the fields that are sent. The signing secret stays. A new URL is checked as the URL of a new subscription is, and with the URL review on, deliveries to it wait until the URL is approved. Deliveries that were made before go to the URL that they were made for.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionWebhooksWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: a.update,
	})
}

// WebhookSubscriptionResponse is a webhook subscription. It never carries its signing secret.
type WebhookSubscriptionResponse struct {
	ID           string           `json:"id"`
	ProjectID    string           `json:"project_id"`
	WebhookURL   string           `json:"webhook_url" doc:"Scheme and host only: the path of a webhook URL can hold a secret."`
	EventTypes   []string         `json:"event_types"`
	Kinds        []domain.RunKind `json:"kinds" doc:"The kinds of run whose events it gets. Empty for every kind."`
	TopLevelOnly bool             `json:"top_level_only" doc:"True leaves out the events of runs that another run started."`
	Enabled      bool             `json:"enabled"`
	CreatedAt    time.Time        `json:"created_at"`
}

type webhookSubscriptionInput struct {
	ID string `path:"webhook_subscription_id"`
}

type webhookSubscriptionOutput struct {
	Body *WebhookSubscriptionResponse
}

// UpdateWebhookSubscriptionRequest is the body of a change. A field that is left out stays.
type UpdateWebhookSubscriptionRequest struct {
	WebhookURL   *string           `json:"webhook_url,omitempty" patch:"set" doc:"The whole URL. The one that a read shows has no path."`
	EventTypes   *[]string         `json:"event_types,omitempty" patch:"set" minItems:"1"`
	Kinds        *[]domain.RunKind `json:"kinds,omitempty" doc:"The kinds of run whose events it gets. Null or empty for every kind."`
	TopLevelOnly *bool             `json:"top_level_only,omitempty" patch:"set"`
	Enabled      *bool             `json:"enabled,omitempty" patch:"set"`
}

type updateWebhookSubscriptionInput struct {
	ID   string `path:"webhook_subscription_id"`
	Body UpdateWebhookSubscriptionRequest
}

//nolint:nilaway // A read or a change that returns no error returns its subscription.
func webhookSubscriptionResponse(sub *domain.WebhookSubscription) *WebhookSubscriptionResponse {
	return &WebhookSubscriptionResponse{
		ID: sub.ID, ProjectID: sub.ProjectID,
		WebhookURL: httputil.RedactURLForLog(sub.WebhookURL), EventTypes: sub.EventTypes, Kinds: append([]domain.RunKind{}, sub.Kinds...),
		TopLevelOnly: sub.TopLevelOnly, Enabled: sub.Active, CreatedAt: sub.CreatedAt,
	}
}

func (a webhookSubscriptionsAPI) get(ctx context.Context, input *webhookSubscriptionInput) (*webhookSubscriptionOutput, error) {
	scope, err := projectWideWebhookScope(ctx)
	if err != nil {
		return nil, err
	}
	subscriptions, err := areaStoreOf[webhookSubscriptionChangeStore](a.s.store)
	if err != nil {
		return nil, err
	}
	sub, err := subscriptions.GetWebhookSubscriptionScoped(ctx, scope, input.ID)
	if err != nil {
		return nil, oneWebhookSubscriptionError(err, "failed to get webhook subscription")
	}
	return &webhookSubscriptionOutput{Body: webhookSubscriptionResponse(sub)}, nil
}

func (a webhookSubscriptionsAPI) update(ctx context.Context, input *updateWebhookSubscriptionInput) (*webhookSubscriptionOutput, error) {
	scope, err := projectWideWebhookScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := a.check(ctx, &input.Body); err != nil {
		return nil, err
	}
	var sub *domain.WebhookSubscription
	details := map[string]any{}
	entry := auditEntry{action: domain.AuditActionWebhookSubscriptionUpdated, resource: resourceWebhookSubscription, id: &input.ID, details: details}
	err = writeRecorded(ctx, a.s, entry, func(subscriptions webhookSubscriptionChangeStore) (bool, error) {
		if sub, err = subscriptions.LockWebhookSubscription(ctx, scope, input.ID); err != nil {
			return false, err
		}
		fields := input.Body.applyTo(sub)
		if len(fields) == 0 {
			return false, nil
		}
		details[fieldChangedFields], details[fieldURLHost], details["event_types"] = fields, urlHost(sub.WebhookURL), sub.EventTypes
		return true, subscriptions.ChangeWebhookSubscription(ctx, scope, sub)
	})
	if err != nil {
		return nil, oneWebhookSubscriptionError(err, "failed to change webhook subscription")
	}
	return &webhookSubscriptionOutput{Body: webhookSubscriptionResponse(sub)}, nil
}

// check holds what the body sends to the rules of a new subscription.
func (a webhookSubscriptionsAPI) check(ctx context.Context, req *UpdateWebhookSubscriptionRequest) error {
	if req.EventTypes != nil {
		if len(*req.EventTypes) == 0 {
			return huma.Error400BadRequest("event_types must name an event type")
		}
		if err := checkWebhookEventTypes(*req.EventTypes); err != nil {
			return err
		}
	}
	if req.Kinds != nil {
		kinds, err := domain.NormalizeWebhookKinds(*req.Kinds)
		if err != nil {
			return huma.Error400BadRequest("kinds must be job, pipeline or workflow")
		}
		req.Kinds = &kinds
	}
	if req.WebhookURL != nil {
		requireTLS := a.s.config != nil && a.s.config.WebhookRequireTLS
		if err := a.s.validateURLWithTLS(ctx, *req.WebhookURL, requireTLS); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}
	return nil
}

// applyTo writes the fields that are sent to sub, and names those that were another value before.
func (r *UpdateWebhookSubscriptionRequest) applyTo(sub *domain.WebhookSubscription) []string {
	var fields []string
	if r.WebhookURL != nil && *r.WebhookURL != sub.WebhookURL {
		sub.WebhookURL = *r.WebhookURL
		fields = append(fields, "webhook_url")
	}
	if r.EventTypes != nil && !slices.Equal(*r.EventTypes, sub.EventTypes) {
		sub.EventTypes = *r.EventTypes
		fields = append(fields, "event_types")
	}
	if r.Kinds != nil && !slices.Equal(*r.Kinds, sub.Kinds) {
		sub.Kinds = *r.Kinds
		fields = append(fields, "kinds")
	}
	if r.TopLevelOnly != nil && *r.TopLevelOnly != sub.TopLevelOnly {
		sub.TopLevelOnly = *r.TopLevelOnly
		fields = append(fields, "top_level_only")
	}
	if r.Enabled != nil && *r.Enabled != sub.Active {
		sub.Active = *r.Enabled
		fields = append(fields, fieldEnabled)
	}
	return fields
}

// projectWideWebhookScope is the project of a caller that is bound to no environment.
func projectWideWebhookScope(ctx context.Context) (store.ProjectScope, error) {
	if err := requireProjectWideWebhookAccess(ctx); err != nil {
		return store.ProjectScope{}, err
	}
	return requestProjectScope(projectIDFromContext(ctx))
}

func oneWebhookSubscriptionError(err error, failed string) error {
	if errors.Is(err, store.ErrWebhookSubscriptionNotFound) {
		return huma.Error404NotFound("webhook subscription not found")
	}
	return webhookSubscriptionWriteError(err, failed)
}
