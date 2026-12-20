package rest

import (
	"context"

	"strait/internal/domain"
)

// waitsOfProject answers the list of a project's waits with the one that find gives.
func waitsOfProject(
	find func(ctx context.Context, projectID string) (*domain.EventTrigger, error),
) func(context.Context, string, string, string, string, string, int, *domain.PageCursor) ([]domain.EventTrigger, error) {
	return func(ctx context.Context, projectID, _, _, _, _ string, _ int, _ *domain.PageCursor) ([]domain.EventTrigger, error) {
		wait, err := find(ctx, projectID)
		if err != nil || wait == nil {
			return nil, err
		}
		return []domain.EventTrigger{*wait}, nil
	}
}
