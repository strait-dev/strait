package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerWebhooks(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/webhook-deliveries", NeedsProject: true})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/settings/url-review", NeedsProject: true})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/url-reviews", NeedsProject: true})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/webhook-subscriptions", NeedsProject: true})

	Add(t, Op[TestWebhookInput, TestWebhookOutput]{
		ID: "test-webhook", Method: http.MethodPost, Path: "/v2/webhook-subscriptions/test",
		Summary: "Test a webhook", Tag: tagWebhooks,
		Description: "Sends a test payload to a webhook URL to verify connectivity.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWebhooksWrite), Idempotent: true, Limit: PerMinute(webhookTestRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleTestWebhook,
	})

	Add(t, Op[ListWebhookDeliveriesInput, ListWebhookDeliveriesOutput]{
		ID: "list-webhook-deliveries", Method: http.MethodGet, Path: "/v2/webhook-deliveries",
		Summary: "List webhook deliveries", Tag: tagWebhooks,
		Description: "Returns a paginated list of webhook delivery attempts.",
		Plane:       PlaneCustomer, Permission: NeedsAny(domain.PermissionWebhooksRead, domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListWebhookDeliveries,
	})

	Add(t, Op[GetWebhookDeliveryInput, GetWebhookDeliveryOutput]{
		ID: "get-webhook-delivery", Method: http.MethodGet, Path: "/v2/webhook-deliveries/{webhook_delivery_id}",
		Summary: "Get a webhook delivery", Tag: tagWebhooks,
		Description: "Returns details of a specific webhook delivery attempt.",
		Plane:       PlaneCustomer, Permission: NeedsAny(domain.PermissionWebhooksRead, domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetWebhookDelivery,
	})

	Add(t, Op[ReplayWebhookDeliveryInput, ReplayWebhookDeliveryOutput]{
		ID: "replay-webhook-delivery", Method: http.MethodPost, Path: "/v2/webhook-deliveries/{webhook_delivery_id}/replay",
		Summary: "Replay a webhook delivery", Tag: tagWebhooks,
		Description: "Replays a webhook delivery with the original payload.",
		Plane:       PlaneCustomer, Permission: NeedsAny(domain.PermissionWebhooksWrite, domain.PermissionRunsWrite),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleReplayWebhookDelivery,
	})

	Add(t, Op[struct{}, WebhookURLReviewOutput]{
		ID: "get-url-review-settings", Method: http.MethodGet, Path: "/v2/settings/url-review",
		Summary: "Get the webhook URL review", Tag: tagWebhooks,
		Description: "Returns whether the project reviews new webhook URLs. Requires the webhooks:read permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWebhooksRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleGetWebhookURLReview,
	})

	Add(t, Op[SetWebhookURLReviewInput, WebhookURLReviewOutput]{
		ID: "update-url-review-settings", Method: http.MethodPatch, Path: "/v2/settings/url-review",
		Summary: "Turn the webhook URL review on or off", Tag: tagWebhooks,
		Description: "With the review on, a delivery to a new or changed webhook URL waits until a project admin approves the URL. It covers the URLs of subscriptions, jobs, waits and pipeline steps. Turning it on approves the URLs in use. Turning it off sends what waits and forgets the approvals. Requires the projects:manage permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionProjectsManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleSetWebhookURLReview,
	})

	Add(t, Op[struct{}, ListURLReviewsOutput]{
		ID: "list-url-reviews", Method: http.MethodGet, Path: "/v2/url-reviews",
		Summary: "List webhook URLs that wait for a review", Tag: tagWebhooks,
		Description: "Returns the URLs that nobody has approved and that have deliveries waiting, the longest wait first, 100 at most. An approval takes a URL off the list. Requires the webhooks:read permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWebhooksRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleListURLReviews,
	})

	Add(t, Op[ApproveWebhookURLInput, ApproveWebhookURLOutput]{
		ID: "approve-url-review", Method: http.MethodPost, Path: "/v2/url-reviews/{url_review_id}/approve",
		Summary: "Approve a webhook URL", Tag: tagWebhooks,
		Description: "Approves a URL that deliveries wait for, and sends them. Requires the projects:manage permission and a key that is not bound to an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionProjectsManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleApproveWebhookURL,
	})

	Add(t, Op[CreateWebhookSubscriptionInput, CreateWebhookSubscriptionOutput]{
		ID: "create-webhook-subscription", Method: http.MethodPost, Path: "/v2/webhook-subscriptions",
		Summary: "Create a webhook subscription", Tag: tagWebhooks,
		Description: "Creates a new webhook subscription to receive event notifications. The body of a delivery that an event produced carries its public id in event_id (evt_), its number in seq, which orders the events of one object, and the shape of its payload in version, 1 today. New fields can be added without a new version. A project has at most 100 active subscriptions. kinds and top_level_only narrow the run events a subscription gets.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWebhooksWrite),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateWebhookSubscription,
	})

	Add(t, Op[ListWebhookSubscriptionsInput, ListWebhookSubscriptionsOutput]{
		ID: "list-webhook-subscriptions", Method: http.MethodGet, Path: "/v2/webhook-subscriptions",
		Summary: "List webhook subscriptions", Tag: tagWebhooks,
		Description: "Returns the webhook subscriptions of the current project, the newest first, a page at a time.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWebhooksRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListWebhookSubscriptions,
	})

	Add(t, Op[DeleteWebhookSubscriptionInput, struct{}]{
		ID: "delete-webhook-subscription", Method: http.MethodDelete, Path: "/v2/webhook-subscriptions/{webhook_subscription_id}",
		Summary: "Delete a webhook subscription", Tag: tagWebhooks,
		Description: "Removes a webhook subscription and cancels its pending deliveries. A request that is already under way may still arrive, signed.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWebhooksWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteWebhookSubscription,
	})

	Add(t, Op[RotateWebhookSecretInput, RotateWebhookSecretOutput]{
		ID: "rotate-webhook-subscription-secret", Method: http.MethodPost, Path: "/v2/webhook-subscriptions/{webhook_subscription_id}/rotate-secret",
		Summary: "Rotate webhook signing secret", Tag: tagWebhooks,
		Description: "Rotates the HMAC signing secret for a webhook subscription with a grace period during which both old and new signatures are sent.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWebhooksWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleRotateWebhookSecret,
	})

	Add(t, Op[TestWebhookSubscriptionInput, TestWebhookOutput]{
		ID: "test-webhook-subscription", Method: http.MethodPost, Path: "/v2/webhook-subscriptions/{webhook_subscription_id}/test",
		Summary: "Test a webhook subscription", Tag: tagWebhooks,
		Description: "Sends a test payload to a saved subscription's stored URL, signed with its signing secret.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionWebhooksWrite), Idempotent: true, Limit: PerMinute(webhookTestRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeRateLimited, CodeInternalError},
		Handle: s.handleTestWebhookSubscription,
	})

	Add(t, Op[struct{}, DeliveryPauseOutput]{
		ID: "get-delivery-pause", Method: http.MethodGet, Path: "/v2/instance/deliveries",
		Summary: "Get the delivery pause", Tag: tagWebhooks,
		Description: "Returns whether deliveries to customers are paused for every project. Requires the internal secret and no X-Project-Id.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleGetDeliveryPause,
	})

	Add(t, Op[PauseDeliveriesInput, DeliveryPauseOutput]{
		ID: "pause-deliveries", Method: http.MethodPost, Path: "/v2/instance/deliveries/pause",
		Summary: "Pause every delivery", Tag: tagWebhooks,
		Description: "Stops deliveries to customers in every project. They wait without using attempts. A request that has left is not called back. Requires the internal secret and no X-Project-Id.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handlePauseDeliveries,
	})

	Add(t, Op[struct{}, DeliveryPauseOutput]{
		ID: "resume-deliveries", Method: http.MethodPost, Path: "/v2/instance/deliveries/resume",
		Summary: "Resume deliveries", Tag: tagWebhooks,
		Description: "Lifts the pause. The deliveries that waited are sent, the oldest first. Requires the internal secret and no X-Project-Id.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleResumeDeliveries,
	})
}
