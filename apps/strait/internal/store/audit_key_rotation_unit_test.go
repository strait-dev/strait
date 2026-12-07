package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

const auditKeyRotationUnitEnvelope = "audit-key-rotation-unit-envelope"

type auditKeyRotationFakeDB struct {
	keys           map[int][]byte
	headEpoch      int
	insertKeyErr   error
	insertEventErr error
	moveHeadErr    error
	lockErr        error
	entries        []recordEntry
	published      int
}

func (db *auditKeyRotationFakeDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	switch {
	case strings.Contains(sql, "INSERT INTO audit_signing_keys"):
		if db.insertKeyErr != nil {
			return pgconn.CommandTag{}, db.insertKeyErr
		}
		if db.keys == nil {
			db.keys = make(map[int][]byte)
		}
		epoch, ok := args[1].(int)
		if !ok {
			return pgconn.CommandTag{}, errors.New("fake audit key db: epoch arg is not int")
		}
		ciphertext, ok := args[2].([]byte)
		if !ok {
			return pgconn.CommandTag{}, errors.New("fake audit key db: key material arg is not []byte")
		}
		db.keys[epoch] = append([]byte(nil), ciphertext...)
	case strings.Contains(sql, "UPDATE record_heads SET key_epoch"):
		if db.moveHeadErr != nil {
			return pgconn.CommandTag{}, db.moveHeadErr
		}
		epoch, ok := args[1].(int)
		if !ok {
			return pgconn.CommandTag{}, errors.New("fake audit key db: head epoch arg is not int")
		}
		db.headEpoch = epoch
	case strings.Contains(sql, "INSERT INTO record_entries"):
		if db.insertEventErr != nil {
			return pgconn.CommandTag{}, db.insertEventErr
		}
		if len(args) != 25 {
			return pgconn.CommandTag{}, errors.New("fake audit key db: entry insert wrong arity")
		}
		db.entries = append(db.entries, recordEntry{
			Action:    args[5].(string),
			SubjectID: args[9].(string),
			Data:      args[13].(string),
			Signature: args[17].(string),
			KeyEpoch:  args[18].(int),
		})
	case strings.Contains(sql, "INSERT INTO event_outbox"):
		db.published++
	}
	return pgconn.NewCommandTag("INSERT 1"), nil
}

func (db *auditKeyRotationFakeDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("fake audit key db: unexpected query")
}

func (db *auditKeyRotationFakeDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	switch {
	case strings.Contains(sql, "FOR UPDATE OF h"):
		return &mockRow{scanFn: func(dest ...any) error {
			if db.lockErr != nil {
				return db.lockErr
			}
			_, stored := db.keys[db.headEpoch]
			*(dest[0].(*int64)) = int64(len(db.entries))
			*(dest[1].(*string)) = ZeroHash
			*(dest[2].(*int)) = db.headEpoch
			*(dest[3].(*bool)) = stored
			*(dest[4].(*string)) = args[1].(string)
			return nil
		}}
	case strings.Contains(sql, "SELECT key_material") && strings.Contains(sql, "FROM audit_signing_keys"):
		return &mockRow{scanFn: func(dest ...any) error {
			epoch, _ := args[1].(int)
			ciphertext, ok := db.keys[epoch]
			if !ok {
				return pgx.ErrNoRows
			}
			*(dest[0].(*[]byte)) = append([]byte(nil), ciphertext...)
			return nil
		}}
	default:
		return &mockRow{scanFn: func(...any) error {
			return errors.New("fake audit key db: unexpected query row")
		}}
	}
}

func TestAuditSigningKeyEpochDerivationUnit(t *testing.T) {
	t.Parallel()

	_, err := DeriveAuditSigningKeyForEpoch("", "project-1", 1)
	require.ErrorContains(t, err, "secret is empty")

	_, err = DeriveAuditSigningKeyForEpochFromRoot(nil, "project-1", 1)
	require.ErrorContains(t, err, "root key is empty")

	keyA, err := DeriveAuditSigningKeyForEpoch("internal-secret", "project-1", 1)
	require.NoError(t, err)
	keyB, err := DeriveAuditSigningKeyForEpoch("internal-secret", "project-1", 1)
	require.NoError(t, err)
	keyOtherEpoch, err := DeriveAuditSigningKeyForEpoch("internal-secret", "project-1", 2)
	require.NoError(t, err)
	keyOtherProject, err := DeriveAuditSigningKeyForEpoch("internal-secret", "project-2", 1)
	require.NoError(t, err)

	require.Len(t, keyA, 32)
	require.Equal(t, keyA, keyB)
	require.NotEqual(t, keyA, keyOtherEpoch)
	require.NotEqual(t, keyA, keyOtherProject)
}

func TestAuditKeyEnvelopeEncryptionUnit(t *testing.T) {
	t.Parallel()

	envelopeKey, err := deriveSecretKey(auditKeyRotationUnitEnvelope)
	require.NoError(t, err)
	plaintext := bytes.Repeat([]byte{7}, 32)

	ciphertext, err := encryptAuditKey(plaintext, envelopeKey)
	require.NoError(t, err)
	require.Greater(t, len(ciphertext), len(plaintext))

	got, err := decryptAuditKey(ciphertext, envelopeKey)
	require.NoError(t, err)
	require.Equal(t, plaintext, got)

	_, err = encryptAuditKey(plaintext, envelopeKey[:31])
	require.ErrorContains(t, err, "envelope key must be 32 bytes")

	_, err = decryptAuditKey(ciphertext[:4], envelopeKey)
	require.ErrorContains(t, err, "ciphertext too short")

	tampered := append([]byte(nil), ciphertext...)
	tampered[len(tampered)-1] ^= 0xff
	_, err = decryptAuditKey(tampered, envelopeKey)
	require.ErrorContains(t, err, "decrypt audit key")
}

func TestGetAuditSigningKeyUnit(t *testing.T) {
	t.Parallel()

	t.Run("returns nil for missing row", func(t *testing.T) {
		t.Parallel()

		got, err := New(&auditKeyRotationFakeDB{}).GetAuditSigningKey(context.Background(), "project-1", 1)
		require.NoError(t, err)
		require.Nil(t, got)
	})

	t.Run("requires configured envelope key for stored ciphertext", func(t *testing.T) {
		t.Parallel()

		db := &auditKeyRotationFakeDB{keys: map[int][]byte{1: []byte("ciphertext")}}
		got, err := New(db).GetAuditSigningKey(context.Background(), "project-1", 1)
		require.ErrorContains(t, err, "secret encryption key is not configured")
		require.Nil(t, got)
	})

	t.Run("decrypts with primary envelope key", func(t *testing.T) {
		t.Parallel()

		envelopeKey, err := deriveSecretKey(auditKeyRotationUnitEnvelope)
		require.NoError(t, err)
		want := bytes.Repeat([]byte{3}, 32)
		ciphertext, err := encryptAuditKey(want, envelopeKey)
		require.NoError(t, err)

		q := New(&auditKeyRotationFakeDB{keys: map[int][]byte{2: ciphertext}})
		q.SetSecretEncryptionKey(auditKeyRotationUnitEnvelope)
		got, err := q.GetAuditSigningKey(context.Background(), "project-1", 2)
		require.NoError(t, err)
		require.Equal(t, want, got)
	})

	t.Run("falls back to old envelope keys", func(t *testing.T) {
		t.Parallel()

		oldEnvelopeKey, err := deriveSecretKey("old-audit-key-envelope")
		require.NoError(t, err)
		want := bytes.Repeat([]byte{9}, 32)
		ciphertext, err := encryptAuditKey(want, oldEnvelopeKey)
		require.NoError(t, err)

		q := New(&auditKeyRotationFakeDB{keys: map[int][]byte{3: ciphertext}})
		q.SetSecretEncryptionKey("new-audit-key-envelope")
		q.SetOldSecretEncryptionKeys([]string{"old-audit-key-envelope"})
		got, err := q.GetAuditSigningKey(context.Background(), "project-1", 3)
		require.NoError(t, err)
		require.Equal(t, want, got)
	})

	t.Run("wraps decrypt failure", func(t *testing.T) {
		t.Parallel()

		q := New(&auditKeyRotationFakeDB{keys: map[int][]byte{4: []byte("too-short")}})
		q.SetSecretEncryptionKey(auditKeyRotationUnitEnvelope)
		got, err := q.GetAuditSigningKey(context.Background(), "project-1", 4)
		require.ErrorContains(t, err, "get audit signing key: decrypt")
		require.Nil(t, got)
	})
}

func TestStoreAuditSigningKeyUnit(t *testing.T) {
	t.Parallel()

	t.Run("requires envelope key", func(t *testing.T) {
		t.Parallel()

		err := New(&auditKeyRotationFakeDB{}).storeAuditSigningKey(context.Background(), "project-1", 1, bytes.Repeat([]byte{1}, 32), "actor-1")
		require.ErrorContains(t, err, "envelope key")
	})

	t.Run("encrypts and inserts key material", func(t *testing.T) {
		t.Parallel()

		db := &auditKeyRotationFakeDB{}
		q := New(db)
		q.SetSecretEncryptionKey(auditKeyRotationUnitEnvelope)
		want := bytes.Repeat([]byte{4}, 32)

		require.NoError(t, q.storeAuditSigningKey(context.Background(), "project-1", 7, want, "actor-1"))
		require.Contains(t, db.keys, 7)
		require.NotEqual(t, want, db.keys[7])

		envelopeKey, err := deriveSecretKey(auditKeyRotationUnitEnvelope)
		require.NoError(t, err)
		got, err := decryptAuditKey(db.keys[7], envelopeKey)
		require.NoError(t, err)
		require.Equal(t, want, got)
	})

	t.Run("wraps insert errors", func(t *testing.T) {
		t.Parallel()

		insertErr := errors.New("insert failed")
		q := New(&auditKeyRotationFakeDB{insertKeyErr: insertErr})
		q.SetSecretEncryptionKey(auditKeyRotationUnitEnvelope)
		err := q.storeAuditSigningKey(context.Background(), "project-1", 1, bytes.Repeat([]byte{1}, 32), "actor-1")
		require.ErrorIs(t, err, insertErr)
		require.ErrorContains(t, err, "store audit signing key: insert")
	})
}

func TestRotateAuditSigningKeyUnit(t *testing.T) {
	t.Parallel()

	t.Run("validates project and envelope configuration", func(t *testing.T) {
		t.Parallel()

		q := New(&auditKeyRotationFakeDB{})
		epoch, err := q.RotateAuditSigningKey(context.Background(), "", "actor-1")
		require.ErrorContains(t, err, "project id is empty")
		require.Zero(t, epoch)

		epoch, err = q.RotateAuditSigningKey(context.Background(), "project-1", "actor-1")
		require.ErrorContains(t, err, "secret encryption key is not configured")
		require.Zero(t, epoch)
	})

	newRotator := func(t *testing.T, db *auditKeyRotationFakeDB) *Queries {
		t.Helper()
		q := New(db)
		q.SetSecretEncryptionKey(auditKeyRotationUnitEnvelope)
		root, err := DeriveAuditSigningKey("audit-root")
		require.NoError(t, err)
		q.SetAuditSigningKey(root)
		return q
	}

	t.Run("appends one signed entry under the new epoch", func(t *testing.T) {
		t.Parallel()

		db := &auditKeyRotationFakeDB{headEpoch: 2}
		epoch, err := newRotator(t, db).RotateAuditSigningKey(context.Background(), "project-1", "actor-1")
		require.NoError(t, err)
		require.Equal(t, 3, epoch)
		require.Equal(t, 3, db.headEpoch)
		require.Len(t, db.entries, 1)
		require.Equal(t, domain.AuditActionKeyRotated, db.entries[0].Action)
		require.Equal(t, "epoch-3", db.entries[0].SubjectID)
		require.Equal(t, 3, db.entries[0].KeyEpoch)
		require.NotEmpty(t, db.entries[0].Signature)
		require.Equal(t, 1, db.published)

		var details map[string]any
		require.NoError(t, json.Unmarshal([]byte(db.entries[0].Data), &details))
		require.InDelta(t, 2, details["previous_epoch"], 0)
		require.InDelta(t, 3, details["new_epoch"], 0)
		require.Equal(t, "actor-1", details["rotated_by"])
	})

	t.Run("wraps rotation step errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			db         *auditKeyRotationFakeDB
			wantString string
		}{
			{name: "lock", db: &auditKeyRotationFakeDB{lockErr: errors.New("lock failed")}, wantString: "lock record head"},
			{name: "store key", db: &auditKeyRotationFakeDB{insertKeyErr: errors.New("insert key failed")}, wantString: "store audit signing key: insert"},
			{name: "move head", db: &auditKeyRotationFakeDB{moveHeadErr: errors.New("update failed")}, wantString: "move record head to the new epoch"},
			{name: "insert entry", db: &auditKeyRotationFakeDB{insertEventErr: errors.New("insert event failed")}, wantString: "insert record entry"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				epoch, err := newRotator(t, tt.db).RotateAuditSigningKey(context.Background(), "project-1", "actor-1")
				require.ErrorContains(t, err, tt.wantString)
				require.Zero(t, epoch)
			})
		}
	})
}
