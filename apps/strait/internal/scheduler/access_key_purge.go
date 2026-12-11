package scheduler

import (
	"context"
	"log/slog"

	"strait/internal/domain"

	"go.opentelemetry.io/otel"
)

const accessKeyPurgeBatch = 500

// purgeDeadAPIKeys removes keys that stopped working longer ago than
// domain.APIKeyRetention. One batch per pass keeps the delete short.
func (r *Reaper) purgeDeadAPIKeys(ctx context.Context) {
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.PurgeDeadAPIKeys")
	defer span.End()

	now, ok := r.retentionNow(ctx, "purge_dead_api_keys")
	if !ok {
		return
	}
	purged, err := r.store.PurgeDeadAPIKeys(ctx, now.Add(-domain.APIKeyRetention), accessKeyPurgeBatch)
	if err != nil {
		slog.Error("failed to purge dead api keys", "error", err)
		return
	}
	if purged > 0 {
		slog.Info("purged dead api keys", "count", purged)
	}
}
