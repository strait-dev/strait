package projects

import (
	"context"
	"time"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// RevokedConnectionTTL is how long a revoked connection's row is kept.
const RevokedConnectionTTL = 30 * 24 * time.Hour

// ConnectionStore is what Connections needs from the database.
type ConnectionStore interface {
	CreateConnection(ctx context.Context, scope store.Scope, c *domain.Connection, tokens crypto.Secret) error
	GetConnection(ctx context.Context, scope store.TenantScope, id string) (*domain.Connection, error)
	ListConnections(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Connection, error)
	OpenConnectionTokens(ctx context.Context, scope store.TenantScope, id string) (crypto.Secret, error)
	UpdateConnectionTokens(ctx context.Context, scope store.TenantScope, id string, tokens crypto.Secret, expiresAt *time.Time) error
	ExpireConnection(ctx context.Context, scope store.TenantScope, id string) error
	RevokeConnection(ctx context.Context, scope store.TenantScope, id string) error
	PurgeRevokedConnections(ctx context.Context, scope store.SystemScope, before time.Time) (int64, error)
}

var _ ConnectionStore = (*store.Queries)(nil)

// Connections keeps the outside accounts an environment may act as, such as a
// model provider key. Tokens are sealed; only Tokens returns them.
type Connections struct {
	store ConnectionStore
}

// NewConnections returns Connections over s.
func NewConnections(s ConnectionStore) Connections {
	return Connections{store: s}
}

// Connect stores an active connection. A revoked connection to the same
// account is made active again.
func (c Connections) Connect(ctx context.Context, scope store.Scope, conn *domain.Connection, tokens crypto.Secret) error {
	return typedWrite(c.store.CreateConnection(ctx, scope, conn, tokens))
}

// Get returns a connection without its tokens.
func (c Connections) Get(ctx context.Context, scope store.TenantScope, id string) (*domain.Connection, error) {
	conn, err := c.store.GetConnection(ctx, scope, id)
	return conn, typed(err)
}

// List returns connections without their tokens.
func (c Connections) List(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Connection, error) {
	list, err := c.store.ListConnections(ctx, scope, limit, cursor)
	return list, typed(err)
}

// Tokens opens a connection's tokens.
func (c Connections) Tokens(ctx context.Context, scope store.TenantScope, id string) (crypto.Secret, error) {
	tokens, err := c.store.OpenConnectionTokens(ctx, scope, id)
	return tokens, typedRead(err)
}

// Refresh replaces the tokens and marks the connection active.
func (c Connections) Refresh(ctx context.Context, scope store.TenantScope, id string, tokens crypto.Secret, expiresAt *time.Time) error {
	return typedWrite(c.store.UpdateConnectionTokens(ctx, scope, id, tokens, expiresAt))
}

// Expire marks a connection's tokens as no longer usable.
func (c Connections) Expire(ctx context.Context, scope store.TenantScope, id string) error {
	return typed(c.store.ExpireConnection(ctx, scope, id))
}

// Revoke drops a connection's tokens.
func (c Connections) Revoke(ctx context.Context, scope store.TenantScope, id string) error {
	return typed(c.store.RevokeConnection(ctx, scope, id))
}

// PurgeRevoked deletes connections revoked more than RevokedConnectionTTL
// before now.
func (c Connections) PurgeRevoked(ctx context.Context, now time.Time) (int64, error) {
	n, err := c.store.PurgeRevokedConnections(ctx, store.NewSystemScope("connection_purge"), now.Add(-RevokedConnectionTTL))
	return n, typed(err)
}
