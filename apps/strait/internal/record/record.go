// Package record is the Record: one hash chain per project that holds its audit
// events. Entries are appended in the transaction of the change they record, are
// never edited, and leave only from the oldest end through Retention.
package record

import (
	"context"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// Store is the storage the Record needs. *store.Queries implements it.
type Store interface {
	CreateAuditEvent(ctx context.Context, ev *domain.AuditEvent) error
	VerifyAuditChain(ctx context.Context, projectID string) (*domain.AuditChainVerification, error)
	VerifyAuditChainIncremental(ctx context.Context, projectID string) (*domain.AuditChainVerification, error)
	GetRecordHead(ctx context.Context, scope store.ProjectScope) (store.RecordHead, error)
	StreamAuditEvents(ctx context.Context, projectID string, filter store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error
}

var _ Store = (*store.Queries)(nil)

// Log is one project's view of the Record. It appends, verifies and exports, and
// offers nothing that changes or removes an entry.
type Log struct {
	store Store
}

// New returns a Log over s. To record a change, pass the store of the
// transaction that makes it.
func New(s Store) *Log {
	return &Log{store: s}
}

// Append adds ev to the end of the scope's chain and fills it with the stored
// entry. It locks the chain's head until the transaction ends, so append after
// the other writes of the transaction.
func (l *Log) Append(ctx context.Context, scope store.ProjectScope, ev *domain.AuditEvent) error {
	if ev == nil {
		return fmt.Errorf("record append: entry is nil")
	}
	if err := scope.Stamp(&ev.ProjectID); err != nil {
		return fmt.Errorf("record append: %w", err)
	}
	if ev.ProjectID == "" {
		return fmt.Errorf("record append: %w", store.ErrMissingScope)
	}
	if err := l.store.CreateAuditEvent(ctx, ev); err != nil {
		return fmt.Errorf("record append: %w", err)
	}
	return nil
}

// Verify checks the scope's chain. With checkpoint set it also records how far
// the chain verified, so a later run finds entries removed from the end. An
// error means the check could not run, not that the chain is broken.
func (l *Log) Verify(ctx context.Context, scope store.ProjectScope, checkpoint bool) (*domain.AuditChainVerification, error) {
	if scope.ProjectID() == "" {
		return nil, fmt.Errorf("record verify: %w", store.ErrMissingScope)
	}
	verify := l.store.VerifyAuditChain
	if checkpoint {
		verify = l.store.VerifyAuditChainIncremental
	}
	result, err := verify(ctx, scope.ProjectID())
	if err != nil {
		return nil, fmt.Errorf("record verify: %w", err)
	}
	return result, nil
}
