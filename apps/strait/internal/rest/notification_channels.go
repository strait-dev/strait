package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/notification"
	"strait/internal/store"
	"strait/internal/usage"
)

// emailChannelTransportConfigured reports whether the server can send email.
// An email channel is accepted only then, so a delivery is never queued for a
// channel that cannot send.
func (s *Server) emailChannelTransportConfigured() bool {
	return s.config != nil && s.config.ResendAPIKey != ""
}

func (s *Server) validateNotificationChannel(ctx context.Context, channelType string, config json.RawMessage) error {
	if channelType == domain.ChannelTypeEmail && !s.emailChannelTransportConfigured() {
		return notification.ErrEmailTransportNotConfigured
	}
	return s.validateNotificationChannelConfig(ctx, channelType, config)
}

type emailChannelConfig struct {
	To string `json:"to"`
}

type incomingWebhookChannelConfig struct {
	WebhookURL string `json:"webhook_url"`
}

type webhookChannelConfig struct {
	URL string `json:"url"`
}

func validateEmailChannelConfig(config json.RawMessage) error {
	var parsed emailChannelConfig
	if err := json.Unmarshal(config, &parsed); err != nil {
		return fmt.Errorf("invalid config JSON: %w", err)
	}
	if parsed.To == "" {
		return errors.New("to is required in config")
	}
	addr, err := mail.ParseAddress(parsed.To)
	if err != nil || addr.Address != parsed.To {
		return errors.New("to must be a plain email address")
	}
	return nil
}

func (s *Server) validateNotificationChannelConfig(ctx context.Context, channelType string, config json.RawMessage) error {
	switch channelType {
	case domain.ChannelTypeEmail:
		return validateEmailChannelConfig(config)
	case domain.ChannelTypeSlack, domain.ChannelTypeDiscord:
		var parsed incomingWebhookChannelConfig
		if err := json.Unmarshal(config, &parsed); err != nil {
			return fmt.Errorf("invalid config JSON: %w", err)
		}
		if parsed.WebhookURL == "" {
			return errors.New("webhook_url is required in config")
		}
		return s.validateWebhookURL(ctx, parsed.WebhookURL)
	case domain.ChannelTypeWebhook:
		var parsed webhookChannelConfig
		if err := json.Unmarshal(config, &parsed); err != nil {
			return fmt.Errorf("invalid config JSON: %w", err)
		}
		if parsed.URL == "" {
			return errors.New("url is required in config")
		}
		return s.validateWebhookURL(ctx, parsed.URL)
	case domain.ChannelTypePagerDuty:
		return notification.ValidatePagerDutyConfig(config)
	default:
		return fmt.Errorf("unsupported channel type: %s", channelType)
	}
}

type CreateNotificationChannelRequest struct {
	ChannelType string          `json:"channel_type" validate:"required,oneof=slack discord webhook email pagerduty"`
	Name        string          `json:"name" validate:"required,max=255"`
	Config      json.RawMessage `json:"config" validate:"required"`
	Enabled     *bool           `json:"enabled,omitempty"`
}
type UpdateNotificationChannelRequest struct {
	Name        *string          `json:"name,omitempty" patch:"set"`
	ChannelType *string          `json:"channel_type,omitempty" patch:"set"`
	Config      *json.RawMessage `json:"config,omitempty" patch:"set"`
	Enabled     *bool            `json:"enabled,omitempty"`
}

type CreateNotificationChannelInput struct {
	Body CreateNotificationChannelRequest
}
type CreateNotificationChannelOutput struct{ Body *domain.NotificationChannel }

// redactNotificationChannel returns a shallow copy with sensitive fields in
// Config redacted. webhook_url, url, and token-bearing keys typically grant
// post privileges to Slack/Discord/Webhook endpoints; returning them in API
// responses is equivalent to leaking the secret. Keys are preserved so the
// caller can see which fields were configured.
func redactNotificationChannel(c *domain.NotificationChannel) *domain.NotificationChannel {
	if c == nil {
		return nil
	}
	out := *c
	if len(c.Config) == 0 {
		return &out
	}
	var parsed map[string]any
	if err := json.Unmarshal(c.Config, &parsed); err != nil {
		out.Config = json.RawMessage(`{}`)
		return &out
	}
	for k := range parsed {
		parsed[k] = "***"
	}
	redacted, err := json.Marshal(parsed)
	if err != nil {
		out.Config = json.RawMessage(`{}`)
		return &out
	}
	out.Config = redacted
	return &out
}

func redactNotificationChannelList(in []domain.NotificationChannel) []domain.NotificationChannel {
	if len(in) == 0 {
		return []domain.NotificationChannel{}
	}
	out := make([]domain.NotificationChannel, len(in))
	for i := range in {
		out[i] = *redactNotificationChannel(&in[i])
	}
	return out
}

func (s *Server) handleCreateNotificationChannel(ctx context.Context, input *CreateNotificationChannelInput) (*CreateNotificationChannelOutput, error) {
	req := input.Body
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if err := s.validateNotificationChannel(ctx, req.ChannelType, req.Config); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	ch := &domain.NotificationChannel{ProjectID: projectID, ChannelType: req.ChannelType, Name: req.Name, Config: req.Config, Enabled: enabled}
	if err := s.admitCreate(ctx, projectID, usage.LimitChannels); err != nil {
		return nil, err
	}
	if err := s.notificationChannelStore().CreateNotificationChannel(ctx, ch); err != nil {
		return nil, internalError("failed to create notification channel", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionNotificationChannelCreated, "notification_channel", ch.ID, map[string]any{
		fieldName:      ch.Name,
		"channel_type": ch.ChannelType,
		fieldEnabled:   ch.Enabled,
	})
	return &CreateNotificationChannelOutput{Body: redactNotificationChannel(ch)}, nil
}

type (
	ListNotificationChannelsInput  struct{}
	ListNotificationChannelsOutput struct {
		Body Page[domain.NotificationChannel]
	}
)

func (s *Server) handleListNotificationChannels(ctx context.Context, _ *ListNotificationChannelsInput) (*ListNotificationChannelsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	channels, err := s.notificationChannelStore().ListNotificationChannelsScoped(ctx, scope)
	if err != nil {
		return nil, internalError("failed to list notification channels", err)
	}
	return &ListNotificationChannelsOutput{Body: wholeList(redactNotificationChannelList(channels))}, nil
}

type GetNotificationChannelInput struct {
	ChannelID string `path:"notification_channel_id"`
}
type GetNotificationChannelOutput struct{ Body *domain.NotificationChannel }

func (s *Server) handleGetNotificationChannel(ctx context.Context, input *GetNotificationChannelInput) (*GetNotificationChannelOutput, error) {
	if input.ChannelID == "" {
		return nil, huma.Error400BadRequest("channel id is required")
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	ch, err := s.notificationChannelStore().GetNotificationChannelScoped(ctx, scope, input.ChannelID)
	if err != nil {
		if errors.Is(err, store.ErrNotificationChannelNotFound) {
			return nil, huma.Error404NotFound("notification channel not found")
		}
		return nil, internalError("failed to get notification channel", err)
	}
	return &GetNotificationChannelOutput{Body: redactNotificationChannel(ch)}, nil
}

type UpdateNotificationChannelInput struct {
	ChannelID string `path:"notification_channel_id"`
	Body      UpdateNotificationChannelRequest
}
type UpdateNotificationChannelOutput struct{ Body *domain.NotificationChannel }

func (s *Server) handleUpdateNotificationChannel(ctx context.Context, input *UpdateNotificationChannelInput) (*UpdateNotificationChannelOutput, error) {
	if input.ChannelID == "" {
		return nil, huma.Error400BadRequest("channel id is required")
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	req := input.Body
	var ch *domain.NotificationChannel
	// The write puts every setting back, so the channel is locked before it is read.
	err = s.inSavepoint(ctx, nil, func(ctx context.Context, _ store.DBTX) error {
		if err := s.lockForEdit(ctx, projectID, store.EditedNotificationChannel, input.ChannelID); err != nil {
			return err
		}
		var err error
		ch, err = s.editNotificationChannel(ctx, scope, input.ChannelID, &req)
		return err
	})
	if err != nil || ch == nil {
		return nil, err
	}
	s.emitAuditEvent(ctx, domain.AuditActionNotificationChannelUpdated, "notification_channel", ch.ID, map[string]any{
		fieldName:          ch.Name,
		"channel_type":     ch.ChannelType,
		fieldChangedFields: changedChannelFields(&req),
	})
	return &UpdateNotificationChannelOutput{Body: redactNotificationChannel(ch)}, nil
}

func (s *Server) editNotificationChannel(
	ctx context.Context, scope store.TenantScope, id string, req *UpdateNotificationChannelRequest,
) (*domain.NotificationChannel, error) {
	ch, err := s.notificationChannelStore().GetNotificationChannelScoped(ctx, scope, id)
	if err != nil {
		if errors.Is(err, store.ErrNotificationChannelNotFound) {
			return nil, huma.Error404NotFound("notification channel not found")
		}
		return nil, internalError("failed to get notification channel", err)
	}
	setIfGiven(&ch.Name, req.Name)
	setIfGiven(&ch.ChannelType, req.ChannelType)
	setIfGiven(&ch.Config, req.Config)
	setIfGiven(&ch.Enabled, req.Enabled)
	if req.Config != nil || req.ChannelType != nil {
		if err := s.validateNotificationChannel(ctx, ch.ChannelType, ch.Config); err != nil {
			return nil, huma.Error400BadRequest(err.Error())
		}
	}
	if err := s.notificationChannelStore().UpdateNotificationChannelScoped(ctx, scope, ch); err != nil {
		if errors.Is(err, store.ErrNotificationChannelNotFound) {
			return nil, huma.Error404NotFound("notification channel not found")
		}
		return nil, internalError("failed to update notification channel", err)
	}
	return ch, nil
}

func changedChannelFields(req *UpdateNotificationChannelRequest) []string {
	changed := make([]string, 0, 4)
	if req.Name != nil {
		changed = append(changed, fieldName)
	}
	if req.ChannelType != nil {
		changed = append(changed, "channel_type")
	}
	if req.Config != nil {
		changed = append(changed, "config")
	}
	if req.Enabled != nil {
		changed = append(changed, fieldEnabled)
	}
	return changed
}

type DeleteNotificationChannelInput struct {
	ChannelID string `path:"notification_channel_id"`
}

func (s *Server) handleDeleteNotificationChannel(ctx context.Context, input *DeleteNotificationChannelInput) (*struct{}, error) {
	if input.ChannelID == "" {
		return nil, huma.Error400BadRequest("channel id is required")
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	if err := s.notificationChannelStore().DeleteNotificationChannelScoped(ctx, scope, input.ChannelID); err != nil {
		if errors.Is(err, store.ErrNotificationChannelNotFound) {
			return nil, huma.Error404NotFound("notification channel not found")
		}
		return nil, internalError("failed to delete notification channel", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionNotificationChannelDeleted, "notification_channel", input.ChannelID, nil)
	return noBody[struct{}]()
}

type ListNotificationDeliveriesInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListNotificationDeliveriesOutput struct {
	Body Page[domain.NotificationDelivery]
}

func (s *Server) handleListNotificationDeliveries(ctx context.Context, input *ListNotificationDeliveriesInput) (*ListNotificationDeliveriesOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	deliveries, err := s.notificationChannelStore().ListNotificationDeliveriesScoped(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list notification deliveries", err)
	}
	return &ListNotificationDeliveriesOutput{Body: paginatedResult(deliveries, limit, func(d domain.NotificationDelivery) string {
		return rowCursor(d.CreatedAt, d.ID)
	})}, nil
}

// setIfGiven puts an update's field on the target when the request carries one.
func setIfGiven[T any](field, given *T) {
	if given != nil {
		*field = *given
	}
}
