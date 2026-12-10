package scheduler

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"go.opentelemetry.io/otel"
)

const accessKeyPurgeBatch = 500

// accessKeyPurgeStore is an optional capability of the reaper's store.
type accessKeyPurgeStore interface {
	PurgeDeadAPIKeys(ctx context.Context, cutoff time.Time, limit int) (int64, error)
}

// The reaper finds this capability by type assertion, so a store that stopped
// matching it would silently keep dead keys forever.
var _ accessKeyPurgeStore = (*store.Queries)(nil)

// purgeDeadAPIKeys removes keys that stopped working longer ago than
// domain.APIKeyRetention. One batch per pass keeps the delete short.
func (r *Reaper) purgeDeadAPIKeys(ctx context.Context) {
	keys, ok := r.store.(accessKeyPurgeStore)
	if !ok {
		return
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.PurgeDeadAPIKeys")
	defer span.End()

	now, ok := r.retentionNow(ctx, "purge_dead_api_keys")
	if !ok {
		return
	}
	purged, err := keys.PurgeDeadAPIKeys(ctx, now.Add(-domain.APIKeyRetention), accessKeyPurgeBatch)
	if err != nil {
		slog.Error("failed to purge dead api keys", "error", err)
		return
	}
	if purged > 0 {
		slog.Info("purged dead api keys", "count", purged)
	}
}
