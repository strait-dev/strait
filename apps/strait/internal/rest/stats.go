package rest

import (
	"context"

	"strait/internal/store"
)

type StatsInput struct{}

// StatsOutput is typed so the OpenAPI document, and the types the dashboard
// generates from it, name the three counts.
type StatsOutput struct{ Body store.QueueStats }

func (s *Server) handleStats(ctx context.Context, _ *StatsInput) (*StatsOutput, error) {
	stats, err := s.queueStats(ctx)
	if err != nil {
		return nil, internalError("failed to get stats", err)
	}
	// A store that has nothing to count may answer no stats at all: that is zero runs, not a 500.
	if stats == nil {
		return &StatsOutput{}, nil
	}
	return &StatsOutput{Body: *stats}, nil
}

// queueStats counts the project's runs, or only those of the environment the
// key is bound to.
func (s *Server) queueStats(ctx context.Context) (*store.QueueStats, error) {
	if environmentIDFromContext(ctx) == "" {
		return s.statsStore().QueueStats(ctx)
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	return s.statsStore().GetQueueStatsScoped(ctx, scope)
}
