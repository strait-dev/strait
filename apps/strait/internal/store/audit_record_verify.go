package store

import (
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"slices"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

const (
	recordCheckpointVerified  = "verified"
	recordCheckpointRetention = "retention_anchor"
)

// recordChainState is what readRecordChain returns besides the entries.
type recordChainState struct {
	hasHead  bool
	headSeq  int64
	headHash string

	anchorSeq       int64
	anchorHash      string
	anchorSignature string
	anchorEpoch     int
	anchorKey       []byte

	verifiedSeq  int64
	verifiedHash string
}

// readRecordChain reads the head, the newest retention anchor, the newest
// verified checkpoint and every entry of one chain, each entry with its stored
// signing key. It is one statement, so a trim or an append that commits while it
// runs is seen entirely or not at all.
func (q *Queries) readRecordChain(
	ctx context.Context,
	projectKey string,
	visit func(state *recordChainState, entry *recordEntry, keyMaterial []byte) (bool, error),
) (*recordChainState, error) {
	query := `
		WITH head AS (
			SELECT last_seq, last_hash FROM record_heads WHERE project_id = $1::uuid
		), anchor AS (
			SELECT seq, entry_hash, signature, key_epoch FROM record_checkpoints
			WHERE project_id = $1::uuid AND kind = 'retention_anchor'
			ORDER BY seq DESC LIMIT 1
		), verified AS (
			SELECT seq, entry_hash FROM record_checkpoints
			WHERE project_id = $1::uuid AND kind = 'verified'
			ORDER BY seq DESC LIMIT 1
		)
		SELECT h.last_seq IS NOT NULL, COALESCE(h.last_seq, 0), COALESCE(h.last_hash, ''),
		       COALESCE(a.seq, 0), COALESCE(a.entry_hash, ''), COALESCE(a.signature, ''), COALESCE(a.key_epoch, 0), ak.key_material,
		       COALESCE(v.seq, 0), COALESCE(v.entry_hash, ''),
		       ` + recordEntryColumns + `, k.key_material
		FROM (SELECT 1) AS one
		LEFT JOIN head h ON true
		LEFT JOIN anchor a ON true
		LEFT JOIN verified v ON true
		LEFT JOIN audit_signing_keys ak ON ak.project_id = $1::uuid AND ak.rotation_epoch = a.key_epoch
		LEFT JOIN record_entries e ON e.project_id = $1::uuid
		LEFT JOIN audit_signing_keys k ON k.project_id = e.project_id AND k.rotation_epoch = e.key_epoch
		ORDER BY e.seq, e.created_at, e.id`

	rows, err := q.db.Query(ctx, query, projectKey)
	if err != nil {
		return nil, fmt.Errorf("read record chain: %w", err)
	}
	defer rows.Close()

	state := &recordChainState{}
	for rows.Next() {
		var (
			entry recordEntry
			key   []byte
		)
		dest := slices.Concat([]any{
			&state.hasHead, &state.headSeq, &state.headHash,
			&state.anchorSeq, &state.anchorHash, &state.anchorSignature, &state.anchorEpoch, &state.anchorKey,
			&state.verifiedSeq, &state.verifiedHash,
		}, entry.destinations(), []any{&key})
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("scan record chain: %w", err)
		}
		more, err := visit(state, &entry, key)
		if err != nil {
			return nil, err
		}
		if !more {
			return state, nil
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read record chain: %w", err)
	}
	return state, nil
}

// recordVerifyKeys opens the stored signing keys of one chain, once per epoch.
type recordVerifyKeys struct {
	q         *Queries
	projectID string
	opened    map[int][]byte
}

// matches reports whether want is the signature that sign produces under the
// key of the epoch. A missing or unreadable key is an error, not a mismatch.
func (k *recordVerifyKeys) matches(epoch int, material []byte, want string, sign func(key []byte) string) (bool, error) {
	key, ok := k.opened[epoch]
	if !ok {
		switch {
		case material != nil:
			opened, err := k.q.openAuditSigningKey(material, k.projectID, epoch)
			if err != nil {
				return false, err
			}
			key = opened
		case epoch == 0:
			key = k.q.auditSigningKey
		default:
			return false, fmt.Errorf("no stored signing key for epoch %d", epoch)
		}
		k.opened[epoch] = key
	}
	if hmac.Equal([]byte(want), []byte(sign(key))) {
		return true, nil
	}
	// Epoch 0 entries written before an encryption key was configured are
	// signed with the root key and have no stored key of their own.
	return epoch == 0 && hmac.Equal([]byte(want), []byte(sign(k.q.auditSigningKey))), nil
}

// recordTail is the end of a chain that verified.
type recordTail struct {
	seq      int64
	hash     string
	keyEpoch int
}

// verifyRecordChain checks the chain from its newest retention anchor, or from
// the start, to the head. A database or key failure is returned as an error; the
// result says the chain is invalid only when the rows themselves are wrong.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,nestif // The verifier walks one chain; its checks share the walk state and have to read in order.
func (q *Queries) verifyRecordChain(ctx context.Context, projectID string) (*domain.AuditChainVerification, recordTail, error) {
	if q.auditSigningKey == nil {
		return nil, recordTail{}, errors.New("audit signing key is not configured")
	}
	projectKey := auditProjectKey(projectID)
	keys := &recordVerifyKeys{q: q, projectID: projectID, opened: map[int][]byte{}}
	result := &domain.AuditChainVerification{ProjectID: projectID, Valid: true}

	var (
		started      bool
		expectedSeq  int64
		expectedPrev string
		tail         recordTail
	)
	broken := func(entryID, format string, args ...any) bool {
		result.Valid = false
		result.BrokenAtID = entryID
		result.Error = fmt.Sprintf(format, args...)
		return false
	}

	state, err := q.readRecordChain(ctx, projectKey, func(state *recordChainState, e *recordEntry, material []byte) (bool, error) {
		if !started {
			started = true
			expectedSeq, expectedPrev = 1, ZeroHash
			if state.anchorSeq > 0 {
				ok, err := keys.matches(state.anchorEpoch, state.anchorKey, state.anchorSignature, func(key []byte) string {
					return recordCheckpointSignature(key, projectKey, recordCheckpointRetention, state.anchorSeq, state.anchorHash)
				})
				if err != nil {
					return false, err
				}
				if !ok {
					return broken("", "retention anchor at seq %d: signature mismatch, it may have been tampered with", state.anchorSeq), nil
				}
				expectedSeq, expectedPrev = state.anchorSeq+1, state.anchorHash
				tail = recordTail{seq: state.anchorSeq, hash: state.anchorHash, keyEpoch: state.anchorEpoch}
			}
		}
		if e.ID == "" {
			return true, nil
		}

		result.EventsChecked++
		if result.FirstEventID == "" {
			result.FirstEventID = e.ID
			result.ChainStart = e.PrevHash
		}
		result.LastEventID = e.ID

		switch {
		case e.Seq < expectedSeq:
			return broken(e.ID, "chain fork at seq %d: entry %s claims a place that is taken", e.Seq, e.ID), nil
		case e.Seq > expectedSeq:
			return broken(e.ID, "chain gap: expected seq %d, found %d at entry %s", expectedSeq, e.Seq, e.ID), nil
		case e.PrevHash != expectedPrev:
			return broken(e.ID, "chain broken at seq %d: prev_hash does not match the entry before it", e.Seq), nil
		case e.hash() != e.EntryHash:
			return broken(e.ID, "entry hash mismatch at seq %d: the entry may have been tampered with", e.Seq), nil
		}
		ok, err := keys.matches(e.KeyEpoch, material, e.Signature, func(key []byte) string {
			return recordSignature(key, e.EntryHash)
		})
		if err != nil {
			return false, err
		}
		if !ok {
			return broken(e.ID, "signature mismatch at seq %d: the entry may have been tampered with", e.Seq), nil
		}
		if e.Seq == state.verifiedSeq && e.EntryHash != state.verifiedHash {
			return broken(e.ID, "entry at seq %d differs from the one verified before", e.Seq), nil
		}
		tail = recordTail{seq: e.Seq, hash: e.EntryHash, keyEpoch: e.KeyEpoch}
		expectedSeq, expectedPrev = e.Seq+1, e.EntryHash
		return true, nil
	})
	if err != nil {
		return nil, recordTail{}, fmt.Errorf("verify audit chain: %w", err)
	}
	if !result.Valid {
		return result, tail, nil
	}

	last := expectedSeq - 1
	switch {
	case !state.hasHead && last > 0:
		broken(result.LastEventID, "chain has entries but no head")
	case state.hasHead && (state.headSeq != last || (last > 0 && state.headHash != expectedPrev)):
		broken(result.LastEventID, "chain ends at seq %d but the head is at seq %d: entries may have been removed or added", last, state.headSeq)
	case state.verifiedSeq > last:
		broken(result.LastEventID, "chain ends at seq %d but was verified to seq %d: entries may have been removed", last, state.verifiedSeq)
	}
	return result, tail, nil
}

// VerifyAuditChain checks the project's Record chain.
func (q *Queries) VerifyAuditChain(ctx context.Context, projectID string) (*domain.AuditChainVerification, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.VerifyAuditChain")
	defer span.End()

	result, _, err := q.verifyRecordChain(ctx, projectID)
	return result, err
}

// VerifyAuditChainIncremental checks the whole chain, so tampering before the
// last checkpoint cannot hide behind a clean tail, and records a verified
// checkpoint at the end of a valid one. The checkpoint lets a later call find
// entries removed from the end.
func (q *Queries) VerifyAuditChainIncremental(ctx context.Context, projectID string) (*domain.AuditChainVerification, error) {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.VerifyAuditChainIncremental")
	defer span.End()

	result, tail, err := q.verifyRecordChain(ctx, projectID)
	if err != nil {
		return nil, err
	}
	result.Incremental = true
	if !result.Valid || result.LastEventID == "" {
		return result, nil
	}
	key, err := q.resolveSigningKeyForEpoch(ctx, projectID, tail.keyEpoch)
	if err != nil {
		return nil, fmt.Errorf("checkpoint verified chain: %w", err)
	}
	if err := q.insertRecordCheckpoint(ctx, auditProjectKey(projectID), recordCheckpointVerified, tail, key); err != nil {
		return nil, err
	}
	return result, nil
}

// insertRecordCheckpoint records a signed checkpoint. A checkpoint that is
// already there is left as it is.
func (q *Queries) insertRecordCheckpoint(ctx context.Context, projectKey, kind string, tail recordTail, key []byte) error {
	signature := ""
	if key != nil {
		signature = recordCheckpointSignature(key, projectKey, kind, tail.seq, tail.hash)
	}
	if _, err := q.db.Exec(ctx, `
		INSERT INTO record_checkpoints (project_id, seq, entry_hash, signature, key_epoch, kind, created_at)
		VALUES ($1::uuid, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (project_id, seq, kind) DO NOTHING`,
		projectKey, tail.seq, tail.hash, signature, tail.keyEpoch, kind, q.recordNow(),
	); err != nil {
		return fmt.Errorf("insert record checkpoint: %w", err)
	}
	return nil
}
