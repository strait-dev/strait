package rest

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// supportGrantStores holds the SupportGrantStore of a mock. A mock without one has no grant.
var supportGrantStores mockKeyed[SupportGrantStore]

// noSupportGrants is a project without a support grant.
type noSupportGrants struct{}

func (noSupportGrants) CreateSupportGrant(context.Context, store.ProjectScope, *domain.SupportGrant, time.Duration) error {
	return nil
}

func (noSupportGrants) ListSupportGrants(context.Context, store.ProjectScope, int, *domain.PageCursor) ([]domain.SupportGrant, error) {
	return nil, nil
}

func (noSupportGrants) RevokeSupportGrant(context.Context, store.ProjectScope, string) error {
	return store.ErrSupportGrantNotFound
}

func (noSupportGrants) GetOpenSupportGrantByHash(context.Context, string) (*domain.SupportGrant, error) {
	return nil, store.ErrSupportGrantNotFound
}

func (noSupportGrants) RecordSupportRead(context.Context, store.ProjectScope, string, domain.AuditEvent) error {
	return store.ErrSupportGrantNotFound
}

func (mock *APIStoreMock) supportGrants() SupportGrantStore {
	if grants, ok := supportGrantStores.get(mock); ok {
		return grants
	}
	return noSupportGrants{}
}

func (mock *APIStoreMock) CreateSupportGrant(ctx context.Context, scope store.ProjectScope, grant *domain.SupportGrant, lifetime time.Duration) error {
	return mock.supportGrants().CreateSupportGrant(ctx, scope, grant, lifetime)
}

func (mock *APIStoreMock) ListSupportGrants(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.SupportGrant, error) {
	return mock.supportGrants().ListSupportGrants(ctx, scope, limit, cursor)
}

func (mock *APIStoreMock) RevokeSupportGrant(ctx context.Context, scope store.ProjectScope, id string) error {
	return mock.supportGrants().RevokeSupportGrant(ctx, scope, id)
}

func (mock *APIStoreMock) GetOpenSupportGrantByHash(ctx context.Context, keyHash string) (*domain.SupportGrant, error) {
	return mock.supportGrants().GetOpenSupportGrantByHash(ctx, keyHash)
}

func (mock *APIStoreMock) RecordSupportRead(ctx context.Context, scope store.ProjectScope, grantID string, entry domain.AuditEvent) error {
	return mock.supportGrants().RecordSupportRead(ctx, scope, grantID, entry)
}
