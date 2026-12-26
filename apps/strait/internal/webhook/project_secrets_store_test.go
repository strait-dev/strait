package webhook

import "strait/internal/store"

var _ ProjectWebhookSecrets = (*store.Queries)(nil)
