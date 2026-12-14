package api

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

// waitsOfKey answers the lookup of the waits on a key with the one wait that find returns.
func waitsOfKey(
	find func(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error),
) func(context.Context, store.TenantScope, string, string, int) ([]domain.EventTrigger, error) {
	return func(ctx context.Context, scope store.TenantScope, eventKey, _ string, _ int) ([]domain.EventTrigger, error) {
		wait, err := find(ctx, eventKey, scope.ProjectID())
		if err != nil || wait == nil {
			return nil, err
		}
		return []domain.EventTrigger{*wait}, nil
	}
}
