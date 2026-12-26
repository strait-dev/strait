package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/crypto/hkdf"

	"strait/internal/domain"
)

// ZeroHash is the prev_hash of the first entry in a chain.
const ZeroHash = "0000000000000000000000000000000000000000000000000000000000000000"

// DeriveAuditSigningKey derives a 32-byte HMAC signing key from the
// internal secret using HKDF-SHA256.
func DeriveAuditSigningKey(secret string) ([]byte, error) {
	if secret == "" {
		return nil, errors.New("audit signing key: secret is empty")
	}
	hkdfReader := hkdf.New(sha256.New, []byte(secret), []byte("audit-event-signing"), nil)
	key := make([]byte, 32)
	if _, err := io.ReadFull(hkdfReader, key); err != nil {
		return nil, fmt.Errorf("audit signing key: hkdf derive: %w", err)
	}
	return key, nil
}

// AppendAuditEvents appends audit events to the Record, in the caller's
// transaction or in one of its own. Events of one project take consecutive places
// at the end of its chain in the order given. Each chain's head is locked once and
// stays locked until the transaction ends, so append after the other writes. The
// events are filled with the stored entries on success; a failure appends none of
// them and leaves them alone. internal/record documents what the data becomes.
func (q *Queries) AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AppendAuditEvents",
		trace.WithAttributes(attribute.Int("record.entries", len(events))))
	defer span.End()

	if err := q.appendRecordEntries(ctx, events); err != nil {
		return fmt.Errorf("append audit events: %w", err)
	}
	return nil
}

// AppendAuditEventsWithCommit is AppendAuditEvents for the last write of a
// transaction that must fail when the append does. In the transaction of a request
// the entries travel with the commit, so the chain is locked for two round trips.
// Their errors come from the commit, and a caller that goes on after a failed
// append must not use it.
func (q *Queries) AppendAuditEventsWithCommit(ctx context.Context, events ...*domain.AuditEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AppendAuditEventsWithCommit",
		trace.WithAttributes(attribute.Int("record.entries", len(events))))
	defer span.End()

	if err := q.appendRecordEntriesAs(ctx, events, recordAppend{announce: true, withCommit: true}); err != nil {
		return fmt.Errorf("append audit events: %w", err)
	}
	return nil
}

// AppendAuditEventsUnannounced is AppendAuditEvents without the record.appended
// outbox event. The caller takes over the event's one job, which is to carry the
// stored entries to the log drain, and so must hand the filled-in entries to the
// drain once its transaction commits. The outbox relay is the only such caller:
// an event it wrote for its own entries would only be read by the relay again.
func (q *Queries) AppendAuditEventsUnannounced(ctx context.Context, events ...*domain.AuditEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AppendAuditEventsUnannounced",
		trace.WithAttributes(attribute.Int("record.entries", len(events))))
	defer span.End()

	if err := q.appendRecordEntriesAs(ctx, events, recordAppend{together: true}); err != nil {
		return fmt.Errorf("append audit events: %w", err)
	}
	return nil
}

// resolveSigningKeyForEpoch returns the per-epoch HMAC signing key used for
// both signing and verification. When secretEncryptionKey is configured, the
// key is read from audit_signing_keys on every call and, on first write for an epoch,
// bootstrapped from q.auditSigningKey so signer and verifier converge on a
// stable per-epoch key independent of in-memory mutations. When no encryption
// key is configured (unit-test / pre-rotation installs), the in-memory
// q.auditSigningKey is used directly, matching the legacy behavior.
//
// NOTE: This method MUST be called from within a transaction (via
// withTxInheritKeys in appendRecordEntries) so the bootstrap INSERT and
// subsequent re-read are atomic with the chain insert. q.db is the tx
// handle in that context.
func (q *Queries) resolveSigningKeyForEpoch(ctx context.Context, projectID string, epoch int) ([]byte, error) {
	q = q.boundTo(projectID)
	if q.secretEncryptionKey == "" {
		return q.auditSigningKey, nil
	}
	stored, err := q.getSigningKeyMaterial(ctx, projectID, epoch)
	if err != nil {
		return nil, fmt.Errorf("resolve signing key: %w", err)
	}
	if stored != nil {
		return q.openAuditSigningKeyCached(stored, projectID, epoch)
	}
	if epoch != 0 {
		return nil, fmt.Errorf("resolve signing key: no stored key for project %s epoch %d", projectID, epoch)
	}
	// Bootstrap: derive a per-(project, epoch) HMAC key from INTERNAL_SECRET
	// and persist it as the stable per-epoch key. This guarantees that every
	// project receives a cryptographically independent signing key even for
	// the pre-rotation epoch: the global q.auditSigningKey is identical
	// across projects and must not be used as the per-epoch key material.
	// The global key remains only as the legacy fallback in VerifyAuditChain
	// for chains written before per-epoch keys existed (epoch 0 with no row).
	// Races are resolved by ON CONFLICT DO NOTHING followed by a re-read.
	derivedKey, err := DeriveAuditSigningKeyForEpochFromRoot(q.auditSigningKey, projectID, epoch)
	if err != nil {
		return nil, fmt.Errorf("resolve signing key: derive: %w", err)
	}
	envelopeKey, err := q.secretKey()
	if err != nil {
		return nil, fmt.Errorf("resolve signing key: envelope: %w", err)
	}
	ciphertext, err := encryptAuditKey(derivedKey, envelopeKey)
	if err != nil {
		return nil, fmt.Errorf("resolve signing key: encrypt: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		INSERT INTO audit_signing_keys (project_id, rotation_epoch, key_material)
		VALUES ($1, $2, $3)
		ON CONFLICT (project_id, rotation_epoch) DO NOTHING
	`, auditProjectKey(projectID), epoch, ciphertext); err != nil {
		return nil, fmt.Errorf("resolve signing key: bootstrap insert: %w", err)
	}
	// Re-read: on conflict, the winning row's ciphertext is what both future
	// signers and verifiers must use.
	stored, err = q.getSigningKeyMaterial(ctx, projectID, epoch)
	if err != nil {
		return nil, fmt.Errorf("resolve signing key: re-read: %w", err)
	}
	if stored == nil {
		// Hard fail: we just inserted ON CONFLICT DO NOTHING and the
		// subsequent read returned nothing. That is only possible if the
		// row was deleted out from under us (impossible inside a tx) or
		// the insert silently succeeded but the read filter is wrong.
		// Falling back to the global q.auditSigningKey would have the
		// signer use a key that the verifier will never look up: future
		// VerifyAuditChain calls would then fail signature comparison on
		// every row we sign here. Refuse instead.
		return nil, fmt.Errorf("resolve signing key: bootstrap inserted for project %s epoch %d but subsequent read returned nothing; refusing to sign under global key to avoid signer/verifier key divergence", projectID, epoch)
	}
	return q.openAuditSigningKeyCached(stored, projectID, epoch)
}

// ListAuditEventsScoped returns the entries of the project that match the filters, newest first
// unless ascending is set. cursor names the last entry of the page before. A soft-deleted project
// lists none.
func (q *Queries) ListAuditEventsScoped(ctx context.Context, scope ProjectScope, actorID, resourceType, resourceID string, limit int, cursor *domain.PageCursor, from, to *time.Time, ascending bool) ([]domain.AuditEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListAuditEventsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list audit events: %w", err)
	}

	query := `SELECT ` + recordEntryColumns + ` FROM record_entries e WHERE e.project_id = $1::uuid AND ` + liveProject("$1")
	args := sqlArgs{auditProjectKey(projectID)}
	filter := func(clause string, value any) {
		args = append(args, value)
		query += fmt.Sprintf(" AND "+clause, len(args))
	}
	query += recordFilter(&args, actorID, resourceType, resourceID)
	// Two appends in the same microsecond give their entries one created_at, so the sequence
	// of the cursor's entry breaks the tie. A trimmed entry has no sequence left, and the
	// cursor then selects from its instant.
	if cursor != nil {
		past := lo.Ternary(ascending, ">", "<")
		if cursor.ID == "" {
			filter("e.created_at "+past+" $%d", cursor.CreatedAt)
		} else {
			createdAt, id := args.add(cursor.CreatedAt), args.add(cursor.ID)
			query += " AND (e.created_at, e.seq) " + past + " (" + createdAt +
				", COALESCE((SELECT c.seq FROM record_entries c WHERE c.project_id = $1::uuid AND c.id = " + id + "), 0))"
		}
	}
	if from != nil {
		filter("e.created_at >= $%d", *from)
	}
	if to != nil {
		filter("e.created_at <= $%d", *to)
	}
	order := lo.Ternary(ascending, "ASC", "DESC")
	args = append(args, limit)
	query += fmt.Sprintf(" ORDER BY e.created_at %s, e.seq %s LIMIT $%d", order, order, len(args))

	events, err := q.queryRecordEntries(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list audit events: %w", err)
	}
	return events, nil
}

// recordFilter is the conditions of the entries of an actor and a subject. An empty value selects all.
//
// The index of the actors leaves out the entries of the relay, so the filter says when it wants none of
// them. They are most of a chain, and a list of them goes by the time.
func recordFilter(args *sqlArgs, actorID, subjectType, subjectID string) string {
	var where string
	if actorID != "" {
		where += " AND e.actor_id = " + args.add(actorID)
		if actorID != RecordRelayActor {
			where += " AND e.actor_id <> '" + RecordRelayActor + "'"
		}
	}
	if subjectType != "" {
		where += " AND e.subject_type = " + args.add(subjectType)
	}
	if subjectID != "" {
		where += " AND e.subject_id = " + args.add(subjectID)
	}
	return where + recordSubjectIndexed(args, subjectType, subjectID)
}

// recordSubjectIndexed is the condition that lets the filter of a subject use an index: the entries
// whose subject is a run have its id in run_id and are found by it, and the others are in an index
// of the entries with none. It is true of every entry that the filter selects.
func recordSubjectIndexed(args *sqlArgs, subjectType, subjectID string) string {
	run, err := uuid.Parse(subjectID)
	names := subjectID != "" && err == nil
	switch {
	case subjectType == recordSubjectRun && names:
		return " AND e.run_id = " + args.add(run.String()) + "::uuid"
	case subjectType == recordSubjectRun && subjectID == "", subjectType == "" && subjectID == "":
		return ""
	case subjectType == "" && names:
		return " AND (e.run_id IS NULL OR e.run_id = " + args.add(run.String()) + "::uuid)"
	default:
		return " AND e.run_id IS NULL"
	}
}

// GetAuditEvent returns one entry by id, scoped to a project, so an id from
// another project is not found.
func (q *Queries) GetAuditEvent(ctx context.Context, projectID, id string) (*domain.AuditEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetAuditEvent")
	defer span.End()

	var entry recordEntry
	err := q.db.QueryRow(ctx,
		`SELECT `+recordEntryColumns+` FROM record_entries e WHERE e.project_id = $1::uuid AND e.id = $2::uuid`,
		auditProjectKey(projectID), id,
	).Scan(entry.destinations()...)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrAuditEventNotFound
		}
		return nil, fmt.Errorf("get audit event: %w", err)
	}
	ev := entry.event()
	return &ev, nil
}

// GetAuditEventScoped returns one entry of the project's chain by id. An id from another project is
// not found, with the error of an id that has no row.
func (q *Queries) GetAuditEventScoped(ctx context.Context, scope ProjectScope, id string) (*domain.AuditEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetAuditEventScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get audit event: %w", err)
	}
	return q.GetAuditEvent(ctx, projectID, id)
}

// AuditStreamFilter selects the entries StreamAuditEvents reads.
type AuditStreamFilter struct {
	ActorID      string
	ResourceType string
	// From and To bound created_at, both inclusive.
	From time.Time
	To   time.Time
	// AfterSeq and UntilSeq bound the chain position: AfterSeq < seq <= UntilSeq.
	// A zero UntilSeq sets no upper bound.
	AfterSeq int64
	UntilSeq int64
}

// StreamAuditEvents calls fn for each matching entry of the project in chain
// order, without holding them all in memory.
func (q *Queries) StreamAuditEvents(ctx context.Context, projectID string, filter AuditStreamFilter, fn func(*domain.AuditEvent) error) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.StreamAuditEvents")
	defer span.End()

	query := `SELECT ` + recordEntryColumns + ` FROM record_entries e
		WHERE e.project_id = $1::uuid AND e.created_at >= $2 AND e.created_at <= $3 AND e.seq > $4`
	args := sqlArgs{auditProjectKey(projectID), filter.From, filter.To, filter.AfterSeq}
	add := func(clause string, value any) {
		args = append(args, value)
		query += fmt.Sprintf(" AND "+clause, len(args))
	}
	if filter.UntilSeq > 0 {
		add("e.seq <= $%d", filter.UntilSeq)
	}
	query += recordFilter(&args, filter.ActorID, filter.ResourceType, "") + " ORDER BY e.seq"

	if err := q.eachRecordEntry(ctx, fn, query, args...); err != nil {
		return fmt.Errorf("stream audit events: %w", err)
	}
	return nil
}

// withTxInheritKeys runs fn inside a fresh transaction when q is pool-backed,
// or inline on q when it is already tx-backed. The nested Queries inherits the
// audit signing key and secret encryption key so audit writes produced by fn
// (e.g. the retention tombstone) sign correctly.
func (q *Queries) withTxInheritKeys(ctx context.Context, fn func(*Queries) error) error {
	_, ok := q.db.(TxBeginner)
	if !ok {
		return fn(q)
	}
	return q.withTx(ctx, fn)
}

// AuditEventsDMLRestricted reports whether the current database role can only
// append to record_entries: no UPDATE on the table or any column, no DELETE and
// no TRUNCATE. It is false for a superuser or the table owner, and where
// record_restrict_role was never run for the role.
func (q *Queries) AuditEventsDMLRestricted(ctx context.Context) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AuditEventsDMLRestricted")
	defer span.End()

	var hasUpdate, hasDelete, hasTruncate, hasColumnUpdate bool
	if err := q.db.QueryRow(ctx, `
		SELECT
			has_table_privilege(current_user, 'record_entries', 'UPDATE'),
			has_table_privilege(current_user, 'record_entries', 'DELETE'),
			has_table_privilege(current_user, 'record_entries', 'TRUNCATE'),
			has_any_column_privilege(current_user, 'record_entries', 'UPDATE')
	`).Scan(&hasUpdate, &hasDelete, &hasTruncate, &hasColumnUpdate); err != nil {
		return false, fmt.Errorf("audit dml privilege check: %w", err)
	}
	return !hasUpdate && !hasDelete && !hasTruncate && !hasColumnUpdate, nil
}
