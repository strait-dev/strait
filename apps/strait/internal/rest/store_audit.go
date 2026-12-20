package rest

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The store of the audit area: the record, its dead letters and the data export.

// AuditStore is what the audit handlers need: appending to the record, reading it,
// verifying its chain and its settings.
type AuditStore interface {
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
	ListAuditEventsScoped(
		ctx context.Context,
		scope store.ProjectScope,
		actorID, resourceType, resourceID string,
		limit int,
		cursor *domain.PageCursor, from, to *time.Time,
		ascending bool,
	) ([]domain.AuditEvent, error)
	GetAuditEventScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.AuditEvent, error)
	StreamAuditEvents(ctx context.Context, projectID string, filter store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error
	GetRecordHead(ctx context.Context, scope store.ProjectScope) (store.RecordHead, error)
	VerifyAuditChain(ctx context.Context, projectID string) (*domain.AuditChainVerification, error)
	VerifyAuditChainIncremental(ctx context.Context, projectID string) (*domain.AuditChainVerification, error)
	GetAuditExportRowCap(ctx context.Context, projectID string) (int64, error)
	SetAuditExportRowCap(ctx context.Context, projectID string, rowCap int64) error
	RotateAuditSigningKey(ctx context.Context, projectID, actorID string) (int, error)
}

// AuditDeadletterStore is what the audit dead letter handlers need.
type AuditDeadletterStore interface {
	CreateAuditEventDeadletter(ctx context.Context, ev *domain.AuditEvent, lastErr string, retryCount int) error
	CountAuditEventsDeadletter(ctx context.Context) (int64, error)
	ListAuditEventsDeadletterByProject(ctx context.Context, projectID string, limit int, cursor string) ([]domain.AuditEvent, []string, []string, error)
	GetAuditEventDeadletter(ctx context.Context, id, projectID string) (*domain.AuditEvent, error)
	DeleteAuditEventDeadletter(ctx context.Context, id, projectID string) error
	MarkAuditDeadletterReclaimed(ctx context.Context, dlqID, newEventID string) error
}

// ExportStore is what the data export handlers stream.
type ExportStore interface {
	StreamJobsScoped(ctx context.Context, scope store.TenantScope, fn func(*domain.Job) error) error
	StreamRunsScoped(ctx context.Context, scope store.TenantScope, from, to time.Time, fn func(*domain.JobRun) error) error
	StreamPipelinesScoped(ctx context.Context, scope store.TenantScope, fn func(*domain.Pipeline) error) error
}

var (
	_ AuditStore           = (*store.Queries)(nil)
	_ AuditDeadletterStore = (*store.Queries)(nil)
	_ ExportStore          = (*store.Queries)(nil)
)

func (s *Server) auditStore() AuditStore { return s.store }

func (s *Server) auditDeadletterStore() AuditDeadletterStore { return s.store }

func (s *Server) exportStore() ExportStore { return s.store }
