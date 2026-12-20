package rest

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/store"
	"strait/internal/usage"
)

// GetEventStorageInput reads the events the project of the caller keeps stored.
type GetEventStorageInput struct{}

// EventStorageResponse is how many events a project keeps stored, against its stored_events limit.
type EventStorageResponse struct {
	Stored int64  `json:"stored" doc:"Events the project keeps stored"`
	Limit  *int64 `json:"limit" doc:"The stored_events limit of the project, or null when it has none"`
	Full   bool   `json:"full" doc:"The project is at its limit: new events are refused with 429 until older ones are deleted"`
}

// GetEventStorageOutput is the answer of the event storage route.
type GetEventStorageOutput struct {
	Body EventStorageResponse
}

func (s *Server) handleGetEventStorage(ctx context.Context, _ *GetEventStorageInput) (*GetEventStorageOutput, error) {
	if s.eventStoreLimit == nil {
		return nil, huma.Error501NotImplemented("usage service not configured")
	}
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project context is required -- authenticate with an API key")
	}
	var tx usage.DBTX
	if t, ok := store.TxFromContext(ctx); ok {
		tx = t
	}
	events, err := s.eventStoreLimit.StoredEvents(ctx, tx, projectID)
	if err != nil {
		return nil, limitSeamError("read stored events", err)
	}
	body := EventStorageResponse{Stored: events.Stored, Full: events.Full()}
	if events.Limited {
		limit := events.Limit
		body.Limit = &limit
	}
	return &GetEventStorageOutput{Body: body}, nil
}
