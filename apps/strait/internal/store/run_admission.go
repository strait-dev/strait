package store

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"

	"github.com/jackc/pgx/v5/pgconn"
)

// ErrAdmissionLockBusy means other triggers held the rows of an admission for
// too long.
var ErrAdmissionLockBusy = errors.New("trigger admission contended")

const (
	// The lock timeout is the shorter one: a statement that waits for a lock would otherwise be
	// ended by the statement timeout first, as a slow statement and not as a contended lock.
	admissionLockTimeout      = "200ms"
	admissionStatementTimeout = "250ms"

	// One statement sets both, because each statement is a round trip made while
	// the transaction holds its connection.
	setAdmissionTimeoutsSQL = "SELECT set_config('statement_timeout', '" + admissionStatementTimeout +
		"', true), set_config('lock_timeout', '" + admissionLockTimeout + "', true)"

	// A null value resets a setting to the connection's own.
	resetAdmissionTimeoutsSQL = `SELECT set_config('statement_timeout', NULL, true), set_config('lock_timeout', NULL, true)`
)

// SetAdmissionTimeouts bounds each statement of an admission transaction and the
// wait for the locks LockAdmission takes. Both last until the transaction ends or
// ResetAdmissionTimeouts runs.
func SetAdmissionTimeouts(ctx context.Context, tx DBTX) error {
	return Defer(ctx, tx, Deferred{SQL: setAdmissionTimeoutsSQL, Failed: func(err error) error {
		return fmt.Errorf("set trigger admission timeouts: %w", err)
	}})
}

// ResetAdmissionTimeouts puts the timeouts of an admission back to the
// connection's own values. SET LOCAL outlives the release of a savepoint, so an
// admission inside a larger transaction calls this before it releases.
func ResetAdmissionTimeouts(ctx context.Context, tx DBTX) error {
	return Defer(ctx, tx, Deferred{SQL: resetAdmissionTimeoutsSQL, Failed: func(err error) error {
		return fmt.Errorf("reset trigger admission timeouts: %w", err)
	}})
}

// AdmissionLockKey is the two-part advisory lock key of a project's admission.
// PostgreSQL keeps the locks taken with two integers apart from the locks taken
// with one bigint, which every other lock of this service uses, among them the
// leader locks and the ones keyed on a text hash. A project's key therefore can
// only meet another project's.
type AdmissionLockKey struct {
	Class  int32
	Object int32
}

// ProjectAdmissionLockKey is the key of a project's admission. Every source of
// runs that counts a limit of the project (an API trigger, a schedule fire, a
// debounce) holds it while it counts and inserts, so two of them cannot both
// take the last free place.
//
// The key is a 64-bit hash of the project id, so two projects can share one in
// about one case in 1.8e19 pairs. Sharing is harmless: the lock excludes, it
// carries no data, so the two projects' admissions wait for each other and
// nothing else changes. It cannot deadlock either, because holders take several
// keys in the order of their value (see LockProjectsAdmission), and two projects
// with one key are one key.
func ProjectAdmissionLockKey(projectID string) AdmissionLockKey {
	h := fnv.New64a()
	_, _ = h.Write([]byte("trigger-limit:"))
	_, _ = h.Write([]byte(projectID))
	sum := h.Sum64()
	return AdmissionLockKey{Class: int32(sum >> 32), Object: int32(sum)} //nolint:gosec // the halves of a hash; wrapping is the point
}

// value orders keys. It is a total order over the pair.
func (k AdmissionLockKey) value() int64 { return int64(k.Class)<<32 | int64(uint32(k.Object)) } //nolint:gosec // reinterprets the low half's bits

const (
	lockAdmissionKeySQL  = "SELECT pg_advisory_xact_lock($1::int, $2::int)"
	lockAdmissionKeysSQL = "SELECT pg_advisory_xact_lock(k.class, k.object) FROM unnest($1::int[], $2::int[]) AS k(class, object)"
)

// LockProjectAdmission takes one project's admission lock until tx ends.
func LockProjectAdmission(ctx context.Context, tx DBTX, projectID string) error {
	key := ProjectAdmissionLockKey(projectID)
	_, err := tx.Exec(ctx, lockAdmissionKeySQL, key.Class, key.Object)
	return err
}

// LockProjectsAdmission takes the admission locks of the projects until tx
// ends, in the order of their keys, so that two holders of overlapping sets
// cannot wait for each other. A lock needed twice is taken once.
func LockProjectsAdmission(ctx context.Context, tx DBTX, projectIDs []string) error {
	keys := make(map[int64]AdmissionLockKey, len(projectIDs))
	for _, id := range projectIDs {
		key := ProjectAdmissionLockKey(id)
		keys[key.value()] = key
	}
	ordered := make([]int64, 0, len(keys))
	for value := range keys {
		ordered = append(ordered, value)
	}
	slices.Sort(ordered)
	switch len(ordered) {
	case 0:
		return nil
	case 1:
		key := keys[ordered[0]]
		_, err := tx.Exec(ctx, lockAdmissionKeySQL, key.Class, key.Object)
		return err
	}
	classes := make([]int32, len(ordered))
	objects := make([]int32, len(ordered))
	for i, value := range ordered {
		classes[i], objects[i] = keys[value].Class, keys[value].Object
	}
	_, err := tx.Exec(ctx, lockAdmissionKeysSQL, classes, objects)
	return err
}

// AdmissionLocks names what an admission locks. An empty field locks nothing.
type AdmissionLocks struct {
	// ProjectID is the project whose admission lock is taken.
	ProjectID string
	// SettingsProjectID is the project whose settings row is locked.
	SettingsProjectID string
	// JobID is the job whose row is locked.
	JobID string
}

// LockAdmission takes the locks of an admission until tx ends, so that two
// triggers under one limit cannot both count the last free place. The order is
// the same for every caller: the project's admission lock, then its settings
// row, then the job's row. A schedule fire takes the first alone, which is why
// the API takes it too. The wait for a lock is bounded by the lock timeout
// SetAdmissionTimeouts sets, which the caller sets first.
//
// On the transaction of an API request the locks travel with the next statement, the
// count they protect (see Defer). The server runs the statements of a round trip one
// after another and gives each its own snapshot, so the count still sees what the
// holder before it committed.
func LockAdmission(ctx context.Context, tx DBTX, locks AdmissionLocks) error {
	if locks.ProjectID != "" {
		key := ProjectAdmissionLockKey(locks.ProjectID)
		if err := lockForAdmission(ctx, tx, lockAdmissionKeySQL, key.Class, key.Object); err != nil {
			return err
		}
	}
	if locks.SettingsProjectID != "" {
		if err := lockForAdmission(ctx, tx,
			"SELECT project_id FROM project_settings WHERE project_id = $1 FOR UPDATE", locks.SettingsProjectID); err != nil {
			return err
		}
	}
	if locks.JobID != "" {
		return lockForAdmission(ctx, tx, "SELECT id FROM jobs WHERE id = $1 FOR UPDATE", locks.JobID)
	}
	return nil
}

// lockForAdmission runs a statement that takes one lock and returns one row.
func lockForAdmission(ctx context.Context, tx DBTX, sql string, args ...any) error {
	return Defer(ctx, tx, Deferred{SQL: sql, Args: args, Rows: 1, Failed: classifyAdmissionLockError})
}

func classifyAdmissionLockError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == pgDeadlockDetected || pgErr.Code == pgLockNotAvailable) {
		return ErrAdmissionLockBusy
	}
	return fmt.Errorf("acquire trigger admission lock: %w", err)
}
