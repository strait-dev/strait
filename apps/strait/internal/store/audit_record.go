package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"golang.org/x/crypto/hkdf"

	"strait/internal/domain"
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

	// RecordRelayActor is the actor of the entries the event relay writes, two for each run. The
	// index of the actors leaves them out by this name (migrations/000174).
	RecordRelayActor = "system:events"

	recordKindAuditEvent = "audit_event"
	// recordSubjectRun marks the subject whose id fills run_id, when it is a UUID. No other entry
	// has a run_id.
	recordSubjectRun = "run"

	recordCanonicalPrefix  = "record:v1"
	recordSignaturePrefix  = "record-signature:v1"
	recordCheckpointPrefix = "record-checkpoint:v1"
)

// recordHeadLockTimeout bounds the wait for a chain's head when the session
// sets no lock_timeout of its own. A variable so a test that runs into the
// bound need not wait for it.
var recordHeadLockTimeout = "20s"

// RecordAppended is the payload of a RecordAppendedTopic event: the entries one
// append added to the event's chain, as an inclusive range of seq.
type RecordAppended struct {
	FirstSeq int64 `json:"first_seq,omitempty"`
	LastSeq  int64 `json:"last_seq,omitempty"`
	// Seq is the single entry named by an event written before events carried a
	// range. It is only read.
	Seq int64 `json:"seq,omitempty"`
}

// Range returns the entries the payload names, and false when it names none.
func (a RecordAppended) Range() (first, last int64, ok bool) {
	first, last = a.FirstSeq, a.LastSeq
	if first == 0 && last == 0 {
		first, last = a.Seq, a.Seq
	}
	return first, last, first > 0 && last >= first
}

// RecordRange names the entries of one chain from FirstSeq through LastSeq.
// ProjectID is the chain as outbox events name it: the nil uuid for the platform.
type RecordRange struct {
	ProjectID string
	FirstSeq  int64
	LastSeq   int64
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

// hash is the entry_hash the entry's fields call for: the SHA-256 of
// recordCanonical over the entry's fields, written field by field so the
// canonical text is never built.
const maxPooledRecordHashBuffer = 4096

var recordHashBufferPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 1024)
		return &buf
	},
}

func takeRecordHashBuffer() *[]byte {
	buf, ok := recordHashBufferPool.Get().(*[]byte)
	if !ok {
		panic("store: record hash buffer pool holds an unexpected value")
	}
	return buf
}

func (e *recordEntry) hash() string {
	pooled := takeRecordHashBuffer()
	buf := (*pooled)[:0]
	buf = append(buf, recordCanonicalPrefix...)
	buf = appendCanonicalField(buf, e.ID)
	buf = appendCanonicalField(buf, e.ProjectID)
	buf = appendCanonicalField(buf, e.EnvironmentID)
	buf = appendCanonicalInt(buf, e.Seq)
	buf = appendCanonicalField(buf, e.Kind)
	buf = appendCanonicalField(buf, e.Action)
	buf = appendCanonicalField(buf, e.RunID)
	buf = appendCanonicalField(buf, e.ActionID)
	buf = appendCanonicalField(buf, e.SubjectType)
	buf = appendCanonicalField(buf, e.SubjectID)
	buf = appendCanonicalField(buf, e.ActorType)
	buf = appendCanonicalField(buf, e.ActorID)
	buf = appendCanonicalField(buf, e.ReasonCode)
	buf = appendCanonicalField(buf, e.Data)
	buf = appendCanonicalField(buf, e.DataHash)
	buf = appendCanonicalField(buf, e.PrevHash)
	buf = appendCanonicalInt(buf, int64(e.KeyEpoch))
	buf = appendCanonicalInt(buf, int64(e.SchemaVersion))
	buf = appendCanonicalField(buf, e.RemoteIP)
	buf = appendCanonicalField(buf, e.UserAgent)
	buf = appendCanonicalField(buf, e.RequestID)
	buf = appendCanonicalField(buf, e.TraceID)
	var stamp [40]byte
	created := e.CreatedAt.UTC().AppendFormat(stamp[:0], time.RFC3339Nano)
	buf = appendCanonicalField(buf, string(created))
	sum := sha256.Sum256(buf)
	if cap(buf) <= maxPooledRecordHashBuffer {
		*pooled = buf[:0]
		recordHashBufferPool.Put(pooled)
	}
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], sum[:])
	return string(out[:])
}

func appendCanonicalField(b []byte, field string) []byte {
	b = appendCanonicalLength(b, len(field))
	return append(b, field...)
}

func appendCanonicalInt(b []byte, n int64) []byte {
	var digits [20]byte
	d := strconv.AppendInt(digits[:0], n, 10)
	b = appendCanonicalLength(b, len(d))
	return append(b, d...)
}

// appendCanonicalLength appends the "\n<length>:" that precedes each field of
// recordCanonical.
func appendCanonicalLength(b []byte, length int) []byte {
	b = append(b, '\n')
	b = strconv.AppendInt(b, int64(length), 10)
	return append(b, ':')
}

// recordCanonical length-delimits the fields, so a value that contains the
// delimiter cannot pass for two values.
//
//nolint:unparam // the canonical helper keeps the prefix visible at every call site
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

// recordHMACScratch is the reusable state of recordMACBytes and recordMAC.
// Its buffers are allocated once per pool entry so slices passed to the
// hash.Hash interface do not escape on every call.
type recordHMACScratch struct {
	hash  hash.Hash
	key   [sha256.BlockSize]byte
	pad   [sha256.BlockSize]byte
	inner [sha256.Size]byte
	outer [sha256.BlockSize + sha256.Size]byte
	stamp [sha256.BlockSize]byte
}

const (
	recordHMACIPadByte = 0x36
	recordHMACOPadByte = 0x5c
)

var recordHMACPool = sync.Pool{New: func() any { return &recordHMACScratch{hash: sha256.New()} }}

func takeRecordHMACScratch() *recordHMACScratch {
	s, ok := recordHMACPool.Get().(*recordHMACScratch)
	if !ok {
		panic("store: record HMAC pool holds an unexpected value")
	}
	return s
}

func recordMACBegin(key []byte) *recordHMACScratch {
	s := takeRecordHMACScratch()
	clear(s.key[:])
	if len(key) > sha256.BlockSize {
		sum := sha256.Sum256(key)
		copy(s.key[:], sum[:])
	} else {
		copy(s.key[:], key)
	}
	for i := range s.key {
		s.pad[i] = s.key[i] ^ recordHMACIPadByte
	}
	s.hash.Reset()
	_, _ = s.hash.Write(s.pad[:])
	return s
}

func recordMACEnd(s *recordHMACScratch) string {
	s.hash.Sum(s.inner[:0])
	s.hash.Reset()
	for i := range s.key {
		s.pad[i] = s.key[i] ^ recordHMACOPadByte
	}
	copy(s.outer[:sha256.BlockSize], s.pad[:])
	copy(s.outer[sha256.BlockSize:], s.inner[:])
	sum := sha256.Sum256(s.outer[:])
	recordHMACPool.Put(s)
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], sum[:])
	return string(out[:])
}

func recordMACWriteString(s *recordHMACScratch, value string) {
	for value != "" {
		n := copy(s.stamp[:], value)
		_, _ = s.hash.Write(s.stamp[:n])
		value = value[n:]
	}
}

func recordMACBytes(key, message []byte) string {
	s := recordMACBegin(key)
	_, _ = s.hash.Write(message)
	return recordMACEnd(s)
}

func recordMAC(key []byte, message string) string {
	s := recordMACBegin(key)
	recordMACWriteString(s, message)
	return recordMACEnd(s)
}

// recordSignature is the signature of an entry with the given hash.
func recordSignature(key []byte, entryHash string) string {
	var buf [160]byte
	message := append(buf[:0], recordSignaturePrefix...)
	message = appendCanonicalField(message, entryHash)
	return recordMACBytes(key, message)
}

// recordCheckpointSignature binds a checkpoint to its chain, kind and place.
func recordCheckpointSignature(key []byte, projectID, kind string, seq int64, entryHash string) string {
	var buf [256]byte
	message := append(buf[:0], recordCheckpointPrefix...)
	message = appendCanonicalField(message, projectID)
	message = appendCanonicalField(message, kind)
	message = appendCanonicalInt(message, seq)
	message = appendCanonicalField(message, entryHash)
	return recordMACBytes(key, message)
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
		return nil, nil //nolint:nilnil // Without a signing key there is no hasher; the caller tests for nil.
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
	// keyMaterial is the epoch's key as audit_signing_keys holds it, nil when the
	// statement saw no row.
	keyMaterial []byte
	// data is the data asked about for this chain, as jsonb stores it.
	data []string
}

// lockRecordHeads locks the head of each project's chain until the transaction
// ends, creating the heads of chains that have no entry, and returns them by
// project. data[i] belongs to a new entry of dataProjects[i]; each head returns
// its data in that order, normalized by jsonb, which is the form the hash covers.
//
// Heads are locked in project order, so that two batches which share chains wait
// for each other instead of deadlocking. A chain created while a batch is locking
// can still be taken out of order; PostgreSQL then aborts one of the two, and the
// writers of multi-project batches fall back to one entry at a time.
func (q *Queries) lockRecordHeads(ctx context.Context, projects, dataProjects, data []string) (map[string]lockedHead, error) {
	// A pool with no lock_timeout would let an append wait for a head for as long
	// as another transaction holds it.
	if err := Defer(ctx, q.db, Deferred{
		SQL: `
		SELECT set_config('lock_timeout', $1, true) WHERE current_setting('lock_timeout') = '0'`,
		Args:   []any{recordHeadLockTimeout},
		Failed: func(err error) error { return fmt.Errorf("bound record head lock: %w", err) },
	}); err != nil {
		return nil, err
	}
	heads, err := q.selectRecordHeadsForUpdate(ctx, projects, dataProjects, data)
	if err != nil || len(heads) == len(projects) {
		return heads, err
	}
	missing := lo.Reject(projects, func(project string, _ int) bool { return lo.HasKey(heads, project) })
	// A concurrent first append makes this wait for its commit and then do
	// nothing, so the second read locks the row either of them created.
	if _, err := q.db.Exec(ctx, `
		INSERT INTO record_heads (project_id, last_seq, last_hash)
		SELECT p, 0, $2 FROM unnest($1::uuid[]) AS p
		ORDER BY p
		ON CONFLICT (project_id) DO NOTHING`, missing, ZeroHash); err != nil {
		return nil, fmt.Errorf("create record heads: %w", err)
	}
	heads, err = q.selectRecordHeadsForUpdate(ctx, projects, dataProjects, data)
	if err != nil {
		return nil, err
	}
	if len(heads) != len(projects) {
		return nil, fmt.Errorf("lock record heads: %d of %d chains have no head this transaction can see", len(projects)-len(heads), len(projects))
	}
	return heads, nil
}

// An array parameter makes PostgreSQL plan a statement anew on every execution,
// because it assumes more elements than a small batch has. That costs more than
// the statement itself for one row, so the append has a scalar form of its
// statements for one chain and one entry, which is what every caller that records
// its own change appends.
const (
	recordHeadsSelect = `
		SELECT h.project_id::text, h.last_seq, h.last_hash, h.key_epoch,
		       (SELECT k.key_material FROM audit_signing_keys k WHERE k.project_id = h.project_id AND k.rotation_epoch = h.key_epoch),
		       ARRAY(
		           SELECT d.data::jsonb::text
		           FROM unnest($2::uuid[], $3::text[]) WITH ORDINALITY AS d(project_id, data, position)
		           WHERE d.project_id = h.project_id
		           ORDER BY d.position)
		FROM record_heads h`
	recordHeadForUpdate  = recordHeadsSelect + ` WHERE h.project_id = $1::uuid FOR UPDATE OF h`
	recordHeadsForUpdate = recordHeadsSelect + ` WHERE h.project_id = ANY($1::uuid[]) ORDER BY h.project_id FOR UPDATE OF h`
)

func (q *Queries) selectRecordHeadsForUpdate(ctx context.Context, projects, dataProjects, data []string) (map[string]lockedHead, error) {
	query, chains := recordHeadsForUpdate, any(projects)
	if len(projects) == 1 {
		query, chains = recordHeadForUpdate, projects[0]
	}
	rows, err := q.db.Query(ctx, query, chains, dataProjects, data)
	if err != nil {
		return nil, fmt.Errorf("lock record heads: %w", err)
	}
	defer rows.Close()

	heads := make(map[string]lockedHead, len(projects))
	for rows.Next() {
		var (
			project string
			head    lockedHead
		)
		if err := rows.Scan(&project, &head.Seq, &head.Hash, &head.keyEpoch, &head.keyMaterial, &head.data); err != nil {
			return nil, fmt.Errorf("scan record head: %w", err)
		}
		heads[project] = head
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock record heads: %w", err)
	}
	return heads, nil
}

// lockRecordHead locks one chain's head, for the work that changes a chain
// without appending to it.
func (q *Queries) lockRecordHead(ctx context.Context, projectKey string) (lockedHead, error) {
	heads, err := q.lockRecordHeads(ctx, []string{projectKey}, nil, nil)
	if err != nil {
		return lockedHead{}, err
	}
	for _, head := range heads {
		return head, nil
	}
	return lockedHead{}, fmt.Errorf("lock record head: %s has none", projectKey)
}

// signingKeyForHead returns the key that signs entries and checkpoints under the
// locked head, or nil when no signing key is configured. Once an encryption key is
// configured it is always the key of the stored row, because the verifier reads that row.
func (q *Queries) signingKeyForHead(ctx context.Context, projectID string, head lockedHead) ([]byte, error) {
	if q.auditSigningKey == nil {
		return nil, nil
	}
	if q.secretEncryptionKey != "" && head.keyMaterial != nil {
		return q.openAuditSigningKeyCached(head.keyMaterial, projectID, head.keyEpoch)
	}
	return q.resolveSigningKeyForEpoch(ctx, projectID, head.keyEpoch)
}

// ErrRecordEntryExists reports an append of an entry id the Record already holds.
// Ids are given once, so a writer that retries reads it as already written.
var ErrRecordEntryExists = errors.New("record entry already exists")

// prepareRecordEntry does what an append can do before it locks anything: it
// checks the ids and makes the data safe to store. DataHash is set here only when
// the data was truncated.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One check or default per field of an entry, before any lock.
func (q *Queries) prepareRecordEntry(ev *domain.AuditEvent) (recordEntry, error) {
	if ev == nil {
		return recordEntry{}, errors.New("event is nil")
	}
	var parsedID uuid.UUID
	if ev.ID == "" {
		generated, err := uuid.NewV7()
		if err != nil {
			return recordEntry{}, fmt.Errorf("record entry id: %w", err)
		}
		parsedID = generated
	} else {
		parsed, err := uuid.Parse(ev.ID)
		if err != nil {
			return recordEntry{}, fmt.Errorf("record entry id: %w", err)
		}
		parsedID = parsed
	}
	id := canonicalUUIDText(ev.ID, parsedID)
	environmentID := ""
	if ev.EnvironmentID != "" {
		parsed, err := uuid.Parse(ev.EnvironmentID)
		if err != nil {
			return recordEntry{}, fmt.Errorf("record entry environment id: %w", err)
		}
		environmentID = canonicalUUIDText(ev.EnvironmentID, parsed)
	}
	// The canonical form is the one the head rows come back under. An id that is
	// not a uuid is left for the database to refuse.
	projectKey := auditProjectKey(ev.ProjectID)
	if parsed, err := uuid.Parse(projectKey); err == nil {
		projectKey = canonicalUUIDText(projectKey, parsed)
	}

	var (
		hasher func([]byte) string
		err    error
	)
	if len(ev.HiddenFields) > 0 {
		if hasher, err = q.hiddenValueHasher(auditProjectID(projectKey)); err != nil {
			return recordEntry{}, err
		}
	}
	data, err := PrepareRecordData(ev.Action, ev.Details, ev.HiddenFields, hasher)
	if err != nil {
		return recordEntry{}, err
	}

	entry := recordEntry{
		ID:            id,
		ProjectID:     projectKey,
		EnvironmentID: environmentID,
		Kind:          recordKindAuditEvent,
		Action:        ev.Action,
		SubjectType:   ev.ResourceType,
		SubjectID:     ev.ResourceID,
		ActorType:     ev.ActorType,
		ActorID:       ev.ActorID,
		Data:          string(data.Stored),
		DataHash:      data.FullHash,
		SchemaVersion: int(domain.AuditEventSchemaVersionCurrent),
		RemoteIP:      ev.RemoteIP,
		UserAgent:     ev.UserAgent,
		RequestID:     ev.RequestID,
		TraceID:       ev.TraceID,
	}
	if ev.ResourceType == recordSubjectRun {
		if parsed, err := uuid.Parse(ev.ResourceID); err == nil {
			entry.RunID = canonicalUUIDText(ev.ResourceID, parsed)
		}
	}
	return entry, nil
}

// canonicalUUIDText returns raw when it is already the canonical lowercase form
// of parsed, and parsed's canonical text otherwise, avoiding a formatting
// allocation for the common case of an id that arrived canonical.
func canonicalUUIDText(raw string, parsed uuid.UUID) string {
	if isCanonicalUUIDText(raw) {
		return raw
	}
	return parsed.String()
}

//nolint:mnd // 36 is the UUID text length and the hyphens sit at fixed positions
func isCanonicalUUIDText(raw string) bool {
	if len(raw) != 36 {
		return false
	}
	for i := range len(raw) {
		c := raw[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
	}
	return true
}

// appendRecordEntries adds the events to the ends of their projects' chains, in
// the caller's transaction or in one of its own. The head locks are taken here,
// after the data is prepared, and the events are filled in only on success.
func (q *Queries) appendRecordEntries(ctx context.Context, events []*domain.AuditEvent) error {
	return q.appendRecordEntriesAs(ctx, events, recordAppend{announce: true})
}

// recordAppend is how an append writes.
type recordAppend struct {
	// announce writes the record.appended events. Only a caller that hands the
	// stored entries to the log drain itself may leave them out.
	announce bool
	// withCommit keeps the writes back until the next statement or the commit of a
	// request's transaction. A write that fails then fails the transaction and not
	// the append.
	withCommit bool
	// together keeps the writes back as withCommit does, and sends them in one round
	// trip before the append returns, so that a failure is the append's own. In a
	// transaction it opens no savepoint: the caller undoes an append that failed.
	together bool
}

func (how recordAppend) write(ctx context.Context, db DBTX, stmt Deferred) error {
	if how.withCommit || how.together {
		return Defer(ctx, db, stmt)
	}
	return stmt.check(db.Exec(ctx, stmt.SQL, stmt.Args...))
}

// appendRecordEntriesAs is appendRecordEntries with a choice of how it writes.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One transaction whose chain locks, hashes and inserts must stay in this order.
func (q *Queries) appendRecordEntriesAs(ctx context.Context, events []*domain.AuditEvent, how recordAppend) error {
	if len(events) == 0 {
		return nil
	}
	entries := make([]recordEntry, len(events))
	for i, ev := range events {
		entry, err := q.prepareRecordEntry(ev)
		if err != nil {
			return err
		}
		entries[i] = entry
	}

	// chains holds the positions of each project's entries, in the order given.
	chains := make(map[string][]int)
	dataProjects := make([]string, len(entries))
	data := make([]string, len(entries))
	for i := range entries {
		chains[entries[i].ProjectID] = append(chains[entries[i].ProjectID], i)
		dataProjects[i] = entries[i].ProjectID
		data[i] = entries[i].Data
	}
	projects := slices.Sorted(maps.Keys(chains))

	inTx := q.withTxInheritKeys
	if _, open := q.db.(pgx.Tx); open && how.together {
		inTx = func(_ context.Context, fn func(*Queries) error) error { return fn(q) }
	}
	err := inTx(ctx, func(tx *Queries) error {
		heads, err := tx.lockRecordHeads(ctx, projects, dataProjects, data)
		if err != nil {
			return err
		}
		tails := make([]RecordHead, len(projects))
		ordered := make([]*recordEntry, 0, len(entries))
		var stamped time.Time
		for p, project := range projects {
			head, ok := heads[project]
			if !ok || len(head.data) != len(chains[project]) {
				return fmt.Errorf("lock record heads: chain %s did not come back with its entries", project)
			}
			key, err := tx.signingKeyForHead(ctx, auditProjectID(project), head)
			if err != nil {
				return err
			}
			tail := head.RecordHead
			for n, i := range chains[project] {
				entry := &entries[i]
				entry.Seq = tail.Seq + 1
				entry.PrevHash = tail.Hash
				entry.KeyEpoch = head.keyEpoch
				entry.Data = head.data[n]
				if entry.DataHash == "" {
					sum := sha256.Sum256([]byte(entry.Data))
					entry.DataHash = hex.EncodeToString(sum[:])
				}
				// The clock of this node, so it follows seq only as far as the
				// clocks of the nodes agree. Distinct within a batch, because
				// readers page by created_at.
				entry.CreatedAt = tx.recordNow()
				if !entry.CreatedAt.After(stamped) {
					entry.CreatedAt = stamped.Add(time.Microsecond)
				}
				stamped = entry.CreatedAt
				entry.EntryHash = entry.hash()
				if key != nil {
					entry.Signature = recordSignature(key, entry.EntryHash)
				}
				tail = RecordHead{Seq: entry.Seq, Hash: entry.EntryHash}
				ordered = append(ordered, entry)
			}
			tails[p] = tail
		}

		if err := tx.insertRecordEntries(ctx, how, ordered); err != nil {
			return err
		}
		if err := tx.moveRecordHeads(ctx, how, projects, tails); err != nil {
			return err
		}
		if how.announce {
			if err := tx.publishRecordAppends(ctx, how, ordered); err != nil {
				return err
			}
		}
		if how.together {
			if err := tx.FlushKept(ctx); err != nil {
				return err
			}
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
	for i, ev := range events {
		*ev = entries[i].event()
	}
	return nil
}

const recordInsertColumns = `
	id, project_id, environment_id, seq, kind, action, run_id, action_id,
	subject_type, subject_id, actor_type, actor_id, reason_code, data, data_hash,
	prev_hash, entry_hash, signature, key_epoch, schema_version,
	remote_ip, user_agent, request_id, trace_id, created_at`

// insertRecordError marks a taken entry id, which is the primary key. A taken
// place in a chain breaks another constraint and stays an ordinary error.
func insertRecordError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "record_entries_pkey" {
		return fmt.Errorf("insert record entries: %w: %w", ErrRecordEntryExists, err)
	}
	return fmt.Errorf("insert record entries: %w", err)
}

// insertRecordEntry writes one entry with no array parameters.
func (q *Queries) insertRecordEntry(ctx context.Context, how recordAppend, e *recordEntry) error {
	return how.write(ctx, q.db, Deferred{SQL: `
		INSERT INTO record_entries (` + recordInsertColumns + `) VALUES (
			$1::uuid, $2::uuid, NULLIF($3, '')::uuid, $4, $5, $6, NULLIF($7, '')::uuid, NULLIF($8, '')::uuid,
			$9, $10, $11, $12, $13, $14::jsonb, $15,
			$16, $17, $18, $19, $20,
			$21, $22, $23, $24, $25
		)`, Args: []any{
		e.ID, e.ProjectID, e.EnvironmentID, e.Seq, e.Kind, e.Action, e.RunID, e.ActionID,
		e.SubjectType, e.SubjectID, e.ActorType, e.ActorID, e.ReasonCode, e.Data, e.DataHash,
		e.PrevHash, e.EntryHash, e.Signature, e.KeyEpoch, e.SchemaVersion,
		e.RemoteIP, e.UserAgent, e.RequestID, e.TraceID, e.CreatedAt,
	}, Failed: insertRecordError})
}

// insertRecordEntries writes the entries in one statement.
func (q *Queries) insertRecordEntries(ctx context.Context, how recordAppend, entries []*recordEntry) error {
	if len(entries) == 1 {
		return q.insertRecordEntry(ctx, how, entries[0])
	}
	n := len(entries)
	var (
		ids, projects, environments     = make([]string, n), make([]string, n), make([]string, n)
		kinds, actions, runs, actionIDs = make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		subjectTypes, subjectIDs        = make([]string, n), make([]string, n)
		actorTypes, actorIDs, reasons   = make([]string, n), make([]string, n), make([]string, n)
		data, dataHashes                = make([]string, n), make([]string, n)
		prevHashes, hashes, signatures  = make([]string, n), make([]string, n), make([]string, n)
		remoteIPs, userAgents           = make([]string, n), make([]string, n)
		requestIDs, traceIDs            = make([]string, n), make([]string, n)
		seqs                            = make([]int64, n)
		keyEpochs, schemaVersions       = make([]int, n), make([]int, n)
		createdAts                      = make([]time.Time, n)
	)
	for i, e := range entries {
		ids[i], projects[i], environments[i] = e.ID, e.ProjectID, e.EnvironmentID
		seqs[i], kinds[i], actions[i], runs[i], actionIDs[i] = e.Seq, e.Kind, e.Action, e.RunID, e.ActionID
		subjectTypes[i], subjectIDs[i] = e.SubjectType, e.SubjectID
		actorTypes[i], actorIDs[i], reasons[i] = e.ActorType, e.ActorID, e.ReasonCode
		data[i], dataHashes[i] = e.Data, e.DataHash
		prevHashes[i], hashes[i], signatures[i] = e.PrevHash, e.EntryHash, e.Signature
		keyEpochs[i], schemaVersions[i] = e.KeyEpoch, e.SchemaVersion
		remoteIPs[i], userAgents[i] = e.RemoteIP, e.UserAgent
		requestIDs[i], traceIDs[i] = e.RequestID, e.TraceID
		createdAts[i] = e.CreatedAt
	}

	const query = `
		INSERT INTO record_entries (` + recordInsertColumns + `)
		SELECT e.id, e.project_id, NULLIF(e.environment_id, '')::uuid, e.seq, e.kind, e.action,
		       NULLIF(e.run_id, '')::uuid, NULLIF(e.action_id, '')::uuid,
		       e.subject_type, e.subject_id, e.actor_type, e.actor_id, e.reason_code, e.data::jsonb, e.data_hash,
		       e.prev_hash, e.entry_hash, e.signature, e.key_epoch, e.schema_version,
		       e.remote_ip, e.user_agent, e.request_id, e.trace_id, e.created_at
		FROM unnest(
			$1::uuid[], $2::uuid[], $3::text[], $4::bigint[], $5::text[], $6::text[], $7::text[], $8::text[],
			$9::text[], $10::text[], $11::text[], $12::text[], $13::text[], $14::text[], $15::text[],
			$16::text[], $17::text[], $18::text[], $19::int[], $20::int[],
			$21::text[], $22::text[], $23::text[], $24::text[], $25::timestamptz[]
		) AS e(` + recordInsertColumns + `)`
	return how.write(ctx, q.db, Deferred{SQL: query, Args: []any{
		ids, projects, environments, seqs, kinds, actions, runs, actionIDs,
		subjectTypes, subjectIDs, actorTypes, actorIDs, reasons, data, dataHashes,
		prevHashes, hashes, signatures, keyEpochs, schemaVersions,
		remoteIPs, userAgents, requestIDs, traceIDs, createdAts,
	}, Failed: insertRecordError})
}

// moveRecordHeads sets each locked head to the new tail of its chain.
func (q *Queries) moveRecordHeads(ctx context.Context, how recordAppend, projects []string, tails []RecordHead) error {
	failed := func(err error) error { return fmt.Errorf("move record heads: %w", err) }
	if len(projects) == 1 {
		return how.write(ctx, q.db, Deferred{SQL: `
			UPDATE record_heads SET last_seq = $2, last_hash = $3, updated_at = now()
			WHERE project_id = $1::uuid`, Args: []any{projects[0], tails[0].Seq, tails[0].Hash}, Failed: failed})
	}
	seqs := make([]int64, len(tails))
	hashes := make([]string, len(tails))
	for i, tail := range tails {
		seqs[i], hashes[i] = tail.Seq, tail.Hash
	}
	return how.write(ctx, q.db, Deferred{SQL: `
		UPDATE record_heads h SET last_seq = t.last_seq, last_hash = t.last_hash, updated_at = now()
		FROM unnest($1::uuid[], $2::bigint[], $3::text[]) AS t(project_id, last_seq, last_hash)
		WHERE h.project_id = t.project_id`, Args: []any{projects, seqs, hashes}, Failed: failed})
}

// publishRecordAppends writes, in the appending transaction, one outbox event per
// chain that names the new entries, which carries them to the log drain. entries
// are grouped by chain and in seq order.
func (q *Queries) publishRecordAppends(ctx context.Context, how recordAppend, entries []*recordEntry) error {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)

	var events []OutboxEvent
	for start := 0; start < len(entries); {
		first := entries[start]
		environment := first.EnvironmentID
		end := start + 1
		for ; end < len(entries) && entries[end].ProjectID == first.ProjectID; end++ {
			if entries[end].EnvironmentID != environment {
				environment = ""
			}
		}
		id, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("record event id: %w", err)
		}
		payload, err := json.Marshal(RecordAppended{FirstSeq: first.Seq, LastSeq: entries[end-1].Seq})
		if err != nil {
			return fmt.Errorf("record event payload: %w", err)
		}
		events = append(events, OutboxEvent{
			ID:            id.String(),
			ProjectID:     first.ProjectID,
			EnvironmentID: environment,
			Topic:         RecordAppendedTopic,
			AggregateType: recordAggregate,
			AggregateID:   first.ProjectID,
			Payload:       payload,
			TraceContext:  carrier.Get("traceparent"),
		})
		start = end
	}
	return how.write(ctx, q.db, outboxInsert(events))
}

// GetRecordHead returns the tail of the project's chain.
func (q *Queries) GetRecordHead(ctx context.Context, scope ProjectScope) (RecordHead, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRecordHead")
	defer span.End()

	projectID, _, err := bindScope(scope)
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

// ListRecordRanges returns the entries the ranges name, in chain order within
// each project. The event relay uses it to forward new entries.
func (q *Queries) ListRecordRanges(ctx context.Context, system SystemScope, ranges []RecordRange) ([]domain.AuditEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRecordRanges")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list record entries: %w", err)
	}
	if len(ranges) == 0 {
		return nil, nil
	}
	projects := make([]string, len(ranges))
	firsts := make([]int64, len(ranges))
	lasts := make([]int64, len(ranges))
	for i, r := range ranges {
		projects[i], firsts[i], lasts[i] = r.ProjectID, r.FirstSeq, r.LastSeq
	}
	return q.queryRecordEntries(ctx, `
		SELECT `+recordEntryColumns+`
		FROM unnest($1::uuid[], $2::bigint[], $3::bigint[]) AS r(project_id, first_seq, last_seq)
		JOIN record_entries e ON e.project_id = r.project_id AND e.seq BETWEEN r.first_seq AND r.last_seq
		ORDER BY e.project_id, e.seq`, projects, firsts, lasts)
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
