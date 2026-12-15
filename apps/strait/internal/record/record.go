// Package record is the Record: one hash chain per project that holds its audit
// events. Entries are appended in the transaction of the change they record, are
// never edited, and leave only from the oldest end through Retention.
package record

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// ErrEntryExists reports that an entry's id is already in the Record. A writer
// that gave the entry its id before the first try reads it as already written.
var ErrEntryExists = store.ErrRecordEntryExists

// Appender is a store that appends audit events. *store.Queries implements it,
// bound to the pool or to a transaction.
type Appender interface {
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
}

// Append adds the entries to the Record in tx's transaction, or in one of its own
// when tx is not bound to one. It is the one way in: a single entry is a batch of
// one. Entries of one project take consecutive places at the end of its chain in
// the order given. Each chain's head is locked once and stays locked until the
// transaction ends, so append after the other writes of the transaction. The
// entries are filled with what was stored; a failure appends none of them.
//
// Append trusts each entry's ProjectID. A caller that has a scope uses
// Log.Append, which refuses another project's entry.
func Append(ctx context.Context, tx Appender, entries ...*domain.AuditEvent) error {
	if err := tx.AppendAuditEvents(ctx, entries...); err != nil {
		return fmt.Errorf("record append: %w", err)
	}
	return nil
}

// AppendWithCommit is Append for the last write of tx, when tx must fail with it.
// In the transaction of a request the entries travel with the commit, which also
// brings their errors.
func AppendWithCommit(ctx context.Context, tx *store.Queries, entries ...*domain.AuditEvent) error {
	if err := tx.AppendAuditEventsWithCommit(ctx, entries...); err != nil {
		return fmt.Errorf("record append: %w", err)
	}
	return nil
}

// Store is the storage the Record needs. *store.Queries implements it.
type Store interface {
	Appender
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

// Append adds the entries to the end of the scope's chain, as the package
// function Append does, after stamping each with the scope's project.
func (l *Log) Append(ctx context.Context, scope store.ProjectScope, entries ...*domain.AuditEvent) error {
	for _, ev := range entries {
		if ev == nil {
			return errors.New("record append: entry is nil")
		}
		if err := scope.Stamp(&ev.ProjectID); err != nil {
			return fmt.Errorf("record append: %w", err)
		}
	}
	return Append(ctx, l.store, entries...)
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
