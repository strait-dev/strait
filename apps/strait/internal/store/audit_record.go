package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"golang.org/x/crypto/hkdf"
)

// The Record is one hash chain per project. An entry's entry_hash covers every
// field of the entry and the entry_hash before it, and its signature is an HMAC
// of that hash under the chain's key, so an edit, a removal, a reorder or an
// insert is found by VerifyAuditChain even when it was made with direct database
// access. record_heads holds the tail: an append locks that row, which orders
// the appends of one project and makes no other project wait.
//
// Entries of actions with no project form the platform chain, stored under the
// nil uuid.

const (
	// RecordAppendedTopic is the outbox topic of a new Record entry. Its payload
	// is a RecordAppended.
	RecordAppendedTopic = "record.appended"
	// recordAggregate is the outbox aggregate type of a chain.
	recordAggregate = "record"

	recordKindAuditEvent = "audit_event"
	// recordSubjectRun marks the subject whose id fills run_id.
	recordSubjectRun = "run"
	// recordHeadLockTimeout bounds the wait for a chain's head when the session
	// sets no lock_timeout of its own.
	recordHeadLockTimeout = "20s"

	recordCanonicalPrefix  = "record:v1"
	recordSignaturePrefix  = "record-signature:v1"
	recordCheckpointPrefix = "record-checkpoint:v1"
)

// RecordAppended is the payload of a RecordAppendedTopic event.
type RecordAppended struct {
	EntryID string `json:"entry_id"`
	Seq     int64  `json:"seq"`
}

// RecordHead is the tail of one chain. The zero value is an empty chain.
type RecordHead struct {
	Seq  int64
	Hash string
}

// recordEntry is one row of record_entries. Empty strings stand for the NULLs of
// environment_id, run_id and action_id.
type recordEntry struct {
	ID            string
	ProjectID     string
	EnvironmentID string
	Seq           int64
	Kind          string
	Action        string
	RunID         string
	ActionID      string
	SubjectType   string
	SubjectID     string
	ActorType     string
	ActorID       string
	ReasonCode    string
	Data          string
	DataHash      string
	PrevHash      string
	EntryHash     string
	Signature     string
	KeyEpoch      int
	SchemaVersion int
	RemoteIP      string
	UserAgent     string
	RequestID     string
	TraceID       string
	CreatedAt     time.Time
}

// recordEntryColumns lists the columns scanRecordEntry reads, from the table
// aliased e. Every column is coalesced so an outer join with no entry scans.
const recordEntryColumns = `
	COALESCE(e.id::text, ''), COALESCE(e.project_id::text, ''), COALESCE(e.environment_id::text, ''),
	COALESCE(e.seq, 0), COALESCE(e.kind, ''), COALESCE(e.action, ''),
	COALESCE(e.run_id::text, ''), COALESCE(e.action_id::text, ''),
	COALESCE(e.subject_type, ''), COALESCE(e.subject_id, ''), COALESCE(e.actor_type, ''), COALESCE(e.actor_id, ''),
	COALESCE(e.reason_code, ''), COALESCE(e.data::text, ''), COALESCE(e.data_hash, ''), COALESCE(e.prev_hash, ''),
	COALESCE(e.entry_hash, ''), COALESCE(e.signature, ''), COALESCE(e.key_epoch, 0), COALESCE(e.schema_version, 0),
	COALESCE(e.remote_ip, ''), COALESCE(e.user_agent, ''), COALESCE(e.request_id, ''), COALESCE(e.trace_id, ''),
	COALESCE(e.created_at, 'epoch'::timestamptz)`

// destinations are the scan targets for recordEntryColumns.
func (e *recordEntry) destinations() []any {
	return []any{
		&e.ID, &e.ProjectID, &e.EnvironmentID,
		&e.Seq, &e.Kind, &e.Action,
		&e.RunID, &e.ActionID,
		&e.SubjectType, &e.SubjectID, &e.ActorType, &e.ActorID,
		&e.ReasonCode, &e.Data, &e.DataHash, &e.PrevHash,
		&e.EntryHash, &e.Signature, &e.KeyEpoch, &e.SchemaVersion,
		&e.RemoteIP, &e.UserAgent, &e.RequestID, &e.TraceID,
		&e.CreatedAt,
	}
}

// event is the entry as the rest of the server reads it.
func (e *recordEntry) event() domain.AuditEvent {
	return domain.AuditEvent{
		ID:            e.ID,
		ProjectID:     auditProjectID(e.ProjectID),
		EnvironmentID: e.EnvironmentID,
		Seq:           e.Seq,
		Kind:          e.Kind,
		ActorID:       e.ActorID,
		ActorType:     e.ActorType,
		Action:        e.Action,
		ResourceType:  e.SubjectType,
		ResourceID:    e.SubjectID,
		Details:       json.RawMessage(e.Data),
		DataHash:      e.DataHash,
		PreviousHash:  e.PrevHash,
		EntryHash:     e.EntryHash,
		Signature:     e.Signature,
		RotationEpoch: e.KeyEpoch,
		SchemaVersion: uint16(e.SchemaVersion), //nolint:gosec // the column is a non-negative smallint
		RemoteIP:      e.RemoteIP,
		UserAgent:     e.UserAgent,
		RequestID:     e.RequestID,
		TraceID:       e.TraceID,
		CreatedAt:     e.CreatedAt.UTC(),
	}
}

// hash is the entry_hash the entry's fields call for.
func (e *recordEntry) hash() string {
	sum := sha256.Sum256([]byte(recordCanonical(recordCanonicalPrefix,
		e.ID, e.ProjectID, e.EnvironmentID, strconv.FormatInt(e.Seq, 10), e.Kind, e.Action,
		e.RunID, e.ActionID, e.SubjectType, e.SubjectID, e.ActorType, e.ActorID, e.ReasonCode,
		e.Data, e.DataHash, e.PrevHash, strconv.Itoa(e.KeyEpoch), strconv.Itoa(e.SchemaVersion),
		e.RemoteIP, e.UserAgent, e.RequestID, e.TraceID, e.CreatedAt.UTC().Format(time.RFC3339Nano),
	)))
	return hex.EncodeToString(sum[:])
}

// recordCanonical length-delimits the fields, so a value that contains the
// delimiter cannot pass for two values.
func recordCanonical(prefix string, fields ...string) string {
	var b strings.Builder
	b.WriteString(prefix)
	for _, field := range fields {
		b.WriteByte('\n')
		b.WriteString(strconv.Itoa(len(field)))
		b.WriteByte(':')
		b.WriteString(field)
	}
	return b.String()
}

func recordMAC(key []byte, message string) string {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(message))
	return hex.EncodeToString(mac.Sum(nil))
}

// recordSignature is the signature of an entry with the given hash.
func recordSignature(key []byte, entryHash string) string {
	return recordMAC(key, recordCanonical(recordSignaturePrefix, entryHash))
}

// recordCheckpointSignature binds a checkpoint to its chain, kind and place.
func recordCheckpointSignature(key []byte, projectID, kind string, seq int64, entryHash string) string {
	return recordMAC(key, recordCanonical(recordCheckpointPrefix, projectID, kind, strconv.FormatInt(seq, 10), entryHash))
}

// SetRecordClock replaces the clock that stamps new entries. Tests use it to
// write entries of a given age.
func (q *Queries) SetRecordClock(now func() time.Time) { q.recordClock = now }

func (q *Queries) recordNow() time.Time {
	now := time.Now
	if q.recordClock != nil {
		now = q.recordClock
	}
	// PostgreSQL keeps microseconds, and the hash must cover the stored value.
	return now().UTC().Truncate(time.Microsecond)
}

// hiddenValueHasher returns the keyed hash that replaces the hidden values of
// one project, or nil when no signing key is configured.
func (q *Queries) hiddenValueHasher(projectID string) (func([]byte) string, error) {
	if q.auditSigningKey == nil {
		return nil, nil
	}
	key := make([]byte, sha256.Size)
	reader := hkdf.New(sha256.New, q.auditSigningKey, []byte("record-hidden-value:project:"+projectID), nil)
	if _, err := io.ReadFull(reader, key); err != nil {
		return nil, fmt.Errorf("derive hidden value key: %w", err)
	}
	return func(value []byte) string { return recordMAC(key, string(value)) }, nil
}

// lockedHead is the head row held by the current transaction.
type lockedHead struct {
	RecordHead
	keyEpoch int
	// keyStored reports whether audit_signing_keys holds the epoch's key.
	keyStored bool
}

// lockRecordHead locks the chain's head row until the transaction ends,
// creating it for the first entry. data is returned as jsonb stores it, which is
// the form the hash covers.
func (q *Queries) lockRecordHead(ctx context.Context, projectKey, data string) (lockedHead, string, error) {
	const query = `
		SELECT h.last_seq, h.last_hash, h.key_epoch,
		       EXISTS (SELECT 1 FROM audit_signing_keys k WHERE k.project_id = h.project_id AND k.rotation_epoch = h.key_epoch),
		       $2::jsonb::text
		FROM record_heads h
		WHERE h.project_id = $1::uuid
		FOR UPDATE OF h`

	var (
		head   lockedHead
		stored string
	)
	scan := func() error {
		return q.db.QueryRow(ctx, query, projectKey, data).Scan(&head.Seq, &head.Hash, &head.keyEpoch, &head.keyStored, &stored)
	}
	// A pool with no lock_timeout would let an append wait for the head for as
	// long as another transaction holds it.
	if _, err := q.db.Exec(ctx, `
		SELECT set_config('lock_timeout', $1, true) WHERE current_setting('lock_timeout') = '0'`, recordHeadLockTimeout); err != nil {
		return lockedHead{}, "", fmt.Errorf("bound record head lock: %w", err)
	}
	err := scan()
	if errors.Is(err, pgx.ErrNoRows) {
		// A concurrent first append makes this wait for its commit and then do
		// nothing, so the second read locks the row either of them created.
		if _, err = q.db.Exec(ctx, `
			INSERT INTO record_heads (project_id, last_seq, last_hash) VALUES ($1::uuid, 0, $2)
			ON CONFLICT (project_id) DO NOTHING`, projectKey, ZeroHash); err != nil {
			return lockedHead{}, "", fmt.Errorf("create record head: %w", err)
		}
		err = scan()
	}
	if err != nil {
		return lockedHead{}, "", fmt.Errorf("lock record head: %w", err)
	}
	return head, stored, nil
}

// signingKeyForHead returns the key that signs entries and checkpoints under the
// locked head, or nil when no signing key is configured.
func (q *Queries) signingKeyForHead(ctx context.Context, projectID string, head lockedHead) ([]byte, error) {
	if q.auditSigningKey == nil {
		return nil, nil
	}
	if !head.keyStored {
		// A key cached by a transaction that rolled back has no row. Dropping it
		// makes the resolver store the row with this transaction.
		q.auditSigningKeyCache.Delete(projectID, head.keyEpoch)
	}
	return q.resolveSigningKeyForEpoch(ctx, projectID, head.keyEpoch)
}

// appendRecordEntry adds ev to the end of its project's chain, in the caller's
// transaction or in one of its own. The head lock is taken here, after the data
// is prepared, and callers append after the change the entry records so the lock
// is held briefly. ev is filled in only on success.
func (q *Queries) appendRecordEntry(ctx context.Context, ev *domain.AuditEvent) error {
	id := ev.ID
	if id == "" {
		generated, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("record entry id: %w", err)
		}
		id = generated.String()
	}
	parsedID, err := uuid.Parse(id)
	if err != nil {
		return fmt.Errorf("record entry id: %w", err)
	}
	environmentID := ""
	if ev.EnvironmentID != "" {
		parsed, err := uuid.Parse(ev.EnvironmentID)
		if err != nil {
			return fmt.Errorf("record entry environment id: %w", err)
		}
		environmentID = parsed.String()
	}
	projectKey := auditProjectKey(ev.ProjectID)
	if parsed, err := uuid.Parse(projectKey); err == nil {
		projectKey = parsed.String()
	}

	var hasher func([]byte) string
	if len(ev.HiddenFields) > 0 {
		if hasher, err = q.hiddenValueHasher(auditProjectID(projectKey)); err != nil {
			return err
		}
	}
	data, err := PrepareRecordData(ev.Action, ev.Details, ev.HiddenFields, hasher)
	if err != nil {
		return err
	}

	entry := recordEntry{
		ID:            parsedID.String(),
		ProjectID:     projectKey,
		EnvironmentID: environmentID,
		Kind:          recordKindAuditEvent,
		Action:        ev.Action,
		SubjectType:   ev.ResourceType,
		SubjectID:     ev.ResourceID,
		ActorType:     ev.ActorType,
		ActorID:       ev.ActorID,
		SchemaVersion: int(domain.AuditEventSchemaVersionCurrent),
		RemoteIP:      ev.RemoteIP,
		UserAgent:     ev.UserAgent,
		RequestID:     ev.RequestID,
		TraceID:       ev.TraceID,
	}
	if ev.ResourceType == recordSubjectRun {
		if parsed, err := uuid.Parse(ev.ResourceID); err == nil {
			entry.RunID = parsed.String()
		}
	}

	err = q.withTxInheritKeys(ctx, func(tx *Queries) error {
		head, stored, err := tx.lockRecordHead(ctx, projectKey, string(data.Stored))
		if err != nil {
			return err
		}
		entry.Seq = head.Seq + 1
		entry.PrevHash = head.Hash
		entry.KeyEpoch = head.keyEpoch
		entry.Data = stored
		entry.DataHash = data.FullHash
		if entry.DataHash == "" {
			sum := sha256.Sum256([]byte(stored))
			entry.DataHash = hex.EncodeToString(sum[:])
		}
		// Stamped under the lock, so time order follows chain order.
		entry.CreatedAt = tx.recordNow()
		entry.EntryHash = entry.hash()

		key, err := tx.signingKeyForHead(ctx, auditProjectID(projectKey), head)
		if err != nil {
			return err
		}
		if key != nil {
			entry.Signature = recordSignature(key, entry.EntryHash)
		}

		if err := tx.insertRecordEntry(ctx, &entry); err != nil {
			return err
		}
		if _, err := tx.db.Exec(ctx, `
			UPDATE record_heads SET last_seq = $2, last_hash = $3, updated_at = now()
			WHERE project_id = $1::uuid`, projectKey, entry.Seq, entry.EntryHash); err != nil {
			return fmt.Errorf("move record head: %w", err)
		}
		if err := tx.publishRecordEntry(ctx, &entry); err != nil {
			return err
		}
		if hook := tx.auditEventPostInsertHook; hook != nil {
			if err := hook(ctx); err != nil {
				return fmt.Errorf("post-insert hook: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	*ev = entry.event()
	return nil
}

func (q *Queries) insertRecordEntry(ctx context.Context, e *recordEntry) error {
	if _, err := q.db.Exec(ctx, `
		INSERT INTO record_entries (
			id, project_id, environment_id, seq, kind, action, run_id, action_id,
			subject_type, subject_id, actor_type, actor_id, reason_code, data, data_hash,
			prev_hash, entry_hash, signature, key_epoch, schema_version,
			remote_ip, user_agent, request_id, trace_id, created_at
		) VALUES (
			$1::uuid, $2::uuid, NULLIF($3, '')::uuid, $4, $5, $6, NULLIF($7, '')::uuid, NULLIF($8, '')::uuid,
			$9, $10, $11, $12, $13, $14::jsonb, $15,
			$16, $17, $18, $19, $20,
			$21, $22, $23, $24, $25
		)`,
		e.ID, e.ProjectID, e.EnvironmentID, e.Seq, e.Kind, e.Action, e.RunID, e.ActionID,
		e.SubjectType, e.SubjectID, e.ActorType, e.ActorID, e.ReasonCode, e.Data, e.DataHash,
		e.PrevHash, e.EntryHash, e.Signature, e.KeyEpoch, e.SchemaVersion,
		e.RemoteIP, e.UserAgent, e.RequestID, e.TraceID, e.CreatedAt,
	); err != nil {
		return fmt.Errorf("insert record entry: %w", err)
	}
	return nil
}

// publishRecordEntry writes the outbox event that carries the entry to the log
// drain, in the transaction that appended it.
func (q *Queries) publishRecordEntry(ctx context.Context, e *recordEntry) error {
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("record event id: %w", err)
	}
	payload, err := json.Marshal(RecordAppended{EntryID: e.ID, Seq: e.Seq})
	if err != nil {
		return fmt.Errorf("record event payload: %w", err)
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return insertOutboxEvents(ctx, q.db, []OutboxEvent{{
		ID:            id.String(),
		ProjectID:     e.ProjectID,
		EnvironmentID: e.EnvironmentID,
		Topic:         RecordAppendedTopic,
		AggregateType: recordAggregate,
		AggregateID:   e.ProjectID,
		Payload:       payload,
		TraceContext:  carrier.Get("traceparent"),
	}})
}

// GetRecordHead returns the tail of the project's chain.
func (q *Queries) GetRecordHead(ctx context.Context, scope ProjectScope) (RecordHead, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRecordHead")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return RecordHead{}, fmt.Errorf("get record head: %w", err)
	}
	var head RecordHead
	err = q.db.QueryRow(ctx, `SELECT last_seq, last_hash FROM record_heads WHERE project_id = $1::uuid`, projectID).
		Scan(&head.Seq, &head.Hash)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return RecordHead{}, fmt.Errorf("get record head: %w", err)
	}
	return head, nil
}

// ListRecordEntriesByID returns the entries with the given ids, in chain order
// within each project. The event relay uses it to forward new entries.
func (q *Queries) ListRecordEntriesByID(ctx context.Context, system SystemScope, ids []string) ([]domain.AuditEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRecordEntriesByID")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list record entries: %w", err)
	}
	ids = outboxRunIDs(ids)
	if len(ids) == 0 {
		return nil, nil
	}
	return q.queryRecordEntries(ctx, `
		SELECT `+recordEntryColumns+`
		FROM record_entries e
		WHERE e.id = ANY($1::uuid[])
		ORDER BY e.project_id, e.seq`, ids)
}

func (q *Queries) queryRecordEntries(ctx context.Context, query string, args ...any) ([]domain.AuditEvent, error) {
	var events []domain.AuditEvent
	err := q.eachRecordEntry(ctx, func(ev *domain.AuditEvent) error {
		events = append(events, *ev)
		return nil
	}, query, args...)
	return events, err
}

func (q *Queries) eachRecordEntry(ctx context.Context, fn func(*domain.AuditEvent) error, query string, args ...any) error {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("query record entries: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var entry recordEntry
		if err := rows.Scan(entry.destinations()...); err != nil {
			return fmt.Errorf("scan record entry: %w", err)
		}
		ev := entry.event()
		if err := fn(&ev); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read record entries: %w", err)
	}
	return nil
}
