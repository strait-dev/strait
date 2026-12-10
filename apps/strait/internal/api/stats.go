package api

import (
	"context"

	"strait/internal/store"
)

type StatsInput struct{}

// StatsOutput is typed so the OpenAPI document, and the types the dashboard
// generates from it, name the three counts.
type StatsOutput struct{ Body store.QueueStats }

func (s *Server) handleStats(ctx context.Context, _ *StatsInput) (*StatsOutput, error) {
	stats, err := s.store.QueueStats(ctx)
	if err != nil {
		return nil, internalError("failed to get stats", err)
	}
	return &StatsOutput{Body: *stats}, nil
}
