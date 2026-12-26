package rest

import (
	"context"

	"strait/internal/store"
)

type WebhookDeliveryStatsInput struct {
	From string `query:"from"`
	To   string `query:"to"`
}
type WebhookDeliveryStatsOutput struct {
	Body Page[store.WebhookEndpointStats]
}

func (s *Server) handleWebhookDeliveryStats(ctx context.Context, input *WebhookDeliveryStatsInput) (*WebhookDeliveryStatsOutput, error) {
	result, err := rangeAnalytics(ctx, s, "WebhookDeliveryStats", "webhook delivery stats", input.From, input.To,
		overRange(AnalyticsStore.GetWebhookDeliveryStats))
	if err != nil {
		return nil, err
	}
	return &WebhookDeliveryStatsOutput{Body: wholeList(result)}, nil
}

type WebhookEndpointHealthInput struct {
	From   string `query:"from"`
	To     string `query:"to"`
	Bucket string `query:"bucket"`
}
type WebhookEndpointHealthOutput struct {
	Body Page[store.WebhookHealthBucket]
}

func (s *Server) handleWebhookEndpointHealth(ctx context.Context, input *WebhookEndpointHealthInput) (*WebhookEndpointHealthOutput, error) {
	result, err := rangeAnalytics(ctx, s, "WebhookEndpointHealth", "webhook endpoint health", input.From, input.To,
		byBucket(input.Bucket, AnalyticsStore.GetWebhookEndpointHealth))
	if err != nil {
		return nil, err
	}
	return &WebhookEndpointHealthOutput{Body: wholeList(result)}, nil
}

type TopFailingWebhooksInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type TopFailingWebhooksOutput struct {
	Body Page[store.TopFailingEndpoint]
}

func (s *Server) handleTopFailingWebhooks(ctx context.Context, input *TopFailingWebhooksInput) (*TopFailingWebhooksOutput, error) {
	result, err := rangeAnalytics(ctx, s, "TopFailingWebhooks", "top failing webhooks", input.From, input.To,
		topN(zeroIsDefault(input.Limit, 10, 100), AnalyticsStore.GetTopFailingWebhooks))
	if err != nil {
		return nil, err
	}
	return &TopFailingWebhooksOutput{Body: wholeList(result)}, nil
}
