package store

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"strait/internal/domain"
)

var (
	// ErrBlobNotFound means object storage holds nothing under the key, or the
	// value is not one the caller may read.
	ErrBlobNotFound = errors.New("blob not found")
	// ErrBlobStoreNotConfigured means a value needs object storage and the
	// server has none.
	ErrBlobStoreNotConfigured = errors.New("object storage is not configured")
	// ErrInvalidBigValue means the declared size or hash of an upload is malformed.
	ErrInvalidBigValue = errors.New("big value needs a size of at least one byte and a lowercase hex SHA-256")
	// ErrBigValueExpired means an upload took longer than the grace period and a
	// sweep has taken its reservation. Nothing is left of it; upload again.
	ErrBigValueExpired = errors.New("big value upload expired")
	// ErrInvalidValueOwner means an owner has no known kind, or an id that is not
	// a canonical UUID.
	ErrInvalidValueOwner = errors.New("big value owner needs a kind, a project id and an id")
)

// BigValueLimitError means a run has uploaded as many values, or as many bytes, as
// one run may.
type BigValueLimitError struct {
	MaxUploads int
	MaxBytes   int64
}

func (e *BigValueLimitError) Error() string {
	return fmt.Sprintf("the run reached its limit of %d uploaded values or %d bytes", e.MaxUploads, e.MaxBytes)
}

// BigValueUnavailableError means a row refers to a value that cannot be read
// now. It wraps ErrBlobNotFound when the object is gone, and the storage error
// when the read may work later.
type BigValueUnavailableError struct {
	Key string
	Err error
}

func (e *BigValueUnavailableError) Error() string {
	return fmt.Sprintf("value unavailable: %s: %v", e.Key, e.Err)
}

// Unwrap returns the cause.
func (e *BigValueUnavailableError) Unwrap() error { return e.Err }

// BigValueIntegrityError means the stored object, or the reference to it, does
// not describe the bytes that were written. The value is never returned.
type BigValueIntegrityError struct {
	Key     string
	Problem BigValueProblem
}

// BigValueProblem says which integrity check failed.
type BigValueProblem string

// The problems.
const (
	BigValueSizeMismatch BigValueProblem = "size_mismatch"
	BigValueHashMismatch BigValueProblem = "hash_mismatch"
	BigValueBadReference BigValueProblem = "bad_reference"
)

func (e *BigValueIntegrityError) Error() string {
	return fmt.Sprintf("value integrity check failed: %s: %s", e.Key, e.Problem)
}

// ValueOwnerKind is the kind of row that refers to a big value.
type ValueOwnerKind string

// The owner kinds, as big_value_refs stores them.
const (
	ValueOwnerEvent ValueOwnerKind = "event"
	ValueOwnerStep  ValueOwnerKind = "step"
	ValueOwnerRun   ValueOwnerKind = "run"
)

// ValueOwner is a row that refers to big values. A value lives until the last of
// its owners is deleted.
type ValueOwner struct {
	ProjectID string
	Kind      ValueOwnerKind
	ID        string
}

// RunValueOwner is a run as the owner of its payload and its result.
func RunValueOwner(projectID, runID string) ValueOwner {
	return ValueOwner{ProjectID: projectID, Kind: ValueOwnerRun, ID: runID}
}

// Check returns ErrInvalidValueOwner for an owner that names no row.
func (o ValueOwner) Check() error {
	known := o.Kind == ValueOwnerEvent || o.Kind == ValueOwnerStep || o.Kind == ValueOwnerRun
	if !known || !isCanonicalUUID(o.ProjectID) || !isCanonicalUUID(o.ID) {
		return ErrInvalidValueOwner
	}
	return nil
}

// BigValueKey is the object key of the value with this id.
func BigValueKey(projectID, id string) string { return "values/" + projectID + "/" + id }

// BigValueID returns the id in key. A key of another project is reported as
// missing, so a caller cannot learn whether another project's value exists.
func BigValueID(projectID, key string) (string, error) {
	id, owned := strings.CutPrefix(key, BigValueKey(projectID, ""))
	if !owned || !isCanonicalUUID(id) {
		return "", BigValueNotFound(key)
	}
	return id, nil
}

// BigValueNotFound is the error of a key under which the caller has no value.
func BigValueNotFound(key string) error {
	return &BigValueUnavailableError{Key: key, Err: ErrBlobNotFound}
}

func isCanonicalUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

// bigValueReach is the condition that one of the owners in the parameters from
// kinds on may read big_values alias v: a run that uploaded it, or an owner that
// refers to it.
func bigValueReach(v, kinds, ids string) string {
	return `EXISTS (
		SELECT 1 FROM unnest(` + kinds + `::text[], ` + ids + `::uuid[]) AS f(kind, id)
		WHERE (f.kind = 'run' AND f.id = ` + v + `.run_id) OR EXISTS (
			SELECT 1 FROM big_value_refs x
			WHERE x.project_id = ` + v + `.project_id AND x.owner_kind = f.kind AND x.owner_id = f.id AND x.value_id = ` + v + `.id))`
}

// LookupBigValue returns the reference of the value under key, with the size and
// hash that were stored, when reader uploaded it or refers to it. Anything else is
// a *BigValueUnavailableError that wraps ErrBlobNotFound.
func LookupBigValue(ctx context.Context, db DBTX, reader ValueOwner, key string) (domain.ValueRef, error) {
	if err := reader.Check(); err != nil {
		return domain.ValueRef{}, err
	}
	id, err := BigValueID(reader.ProjectID, key)
	if err != nil {
		return domain.ValueRef{}, err
	}
	rows, err := db.Query(ctx, `
		SELECT v.size_bytes, v.sha256 FROM big_values v
		WHERE v.project_id = $1 AND v.id = $2 AND v.state IN ('stored', 'used') AND `+bigValueReach("v", "$3", "$4"),
		reader.ProjectID, id, []string{string(reader.Kind)}, []string{reader.ID})
	if err != nil {
		return domain.ValueRef{}, fmt.Errorf("look up big value: %w", err)
	}
	defer rows.Close()
	ref := domain.ValueRef{Key: key}
	found := rows.Next()
	if found {
		var sum []byte
		if err := rows.Scan(&ref.Size, &sum); err != nil {
			return domain.ValueRef{}, fmt.Errorf("scan big value: %w", err)
		}
		ref.SHA256 = hex.EncodeToString(sum)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return domain.ValueRef{}, fmt.Errorf("look up big value: %w", err)
	}
	if !found {
		return domain.ValueRef{}, BigValueNotFound(key)
	}
	return ref, nil
}

// TakeBigValues makes owner refer to the values. Call it once, in the
// transaction that writes the references into the owner's row. After the commit
// the values stay until the owner is deleted; after a rollback nothing changed.
//
// from says who the references come from: each value must have been uploaded by a
// run in it, or be referred to by an owner in it. It comes from the server's own
// rows, never from a request.
//
// It refuses all of them when one is unknown, expired or out of the reach of from
// (a *BigValueUnavailableError that wraps ErrBlobNotFound), or has another size or
// hash than was stored (a *BigValueIntegrityError). The transaction stays usable.
// Taking a value twice is fine, so a repeated save succeeds.
func TakeBigValues(ctx context.Context, tx DBTX, owner ValueOwner, from []ValueOwner, refs ...domain.ValueRef) error {
	if err := owner.Check(); err != nil {
		return err
	}
	kinds, fromIDs := make([]string, len(from)), make([]string, len(from))
	for i, source := range from {
		if err := source.Check(); err != nil {
			return err
		}
		if source.ProjectID != owner.ProjectID {
			return ErrInvalidValueOwner
		}
		kinds[i], fromIDs[i] = string(source.Kind), source.ID
	}
	if len(refs) == 0 {
		return nil
	}
	ids, err := bigValueIDs(owner.ProjectID, refs)
	if err != nil {
		return err
	}

	found, err := lockBigValues(ctx, tx, owner.ProjectID, ids, kinds, fromIDs)
	if err != nil {
		return err
	}
	for i, ref := range refs {
		stored, ok := found[ids[i]]
		if !ok {
			return BigValueNotFound(ref.Key)
		}
		if stored != ref {
			return &BigValueIntegrityError{Key: ref.Key, Problem: BigValueBadReference}
		}
	}
	if _, err := tx.Exec(ctx, `
		WITH taken AS (
			UPDATE big_values SET state = 'used', sweep_after = NULL
			WHERE project_id = $1 AND id = ANY($4::uuid[])
			RETURNING id
		)
		INSERT INTO big_value_refs (project_id, owner_kind, owner_id, value_id)
		SELECT $1, $2, $3, id FROM taken
		ON CONFLICT DO NOTHING`,
		owner.ProjectID, string(owner.Kind), owner.ID, ids); err != nil {
		return fmt.Errorf("take big values: %w", err)
	}
	return nil
}

// ValueTake is one reference that the caller's transaction writes into the row of Owner. From is who the
// reference comes from.
type ValueTake struct {
	Owner ValueOwner
	From  ValueOwner
	Ref   domain.ValueRef
}

// TakeEachBigValue is TakeBigValues for many owners of one project. It takes two statements however many
// there are, locks the values in one order, and holds each take to its own From.
func TakeEachBigValue(ctx context.Context, tx DBTX, takes []ValueTake) error {
	if len(takes) == 0 {
		return nil
	}
	projectID := takes[0].Owner.ProjectID
	n := len(takes)
	ids, kinds, owners := make([]string, n), make([]string, n), make([]string, n)
	fromKinds, fromIDs := make([]string, n), make([]string, n)
	for i := range takes {
		take := &takes[i]
		if err := errors.Join(take.Owner.Check(), take.From.Check()); err != nil {
			return err
		}
		if take.Owner.ProjectID != projectID || take.From.ProjectID != projectID {
			return ErrInvalidValueOwner
		}
		id, err := BigValueID(projectID, take.Ref.Key)
		if err != nil {
			return err
		}
		ids[i], kinds[i], owners[i] = id, string(take.Owner.Kind), take.Owner.ID
		fromKinds[i], fromIDs[i] = string(take.From.Kind), take.From.ID
	}

	if err := lockValueTakes(ctx, tx, projectID, takes, ids, fromKinds, fromIDs); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		WITH taken AS (
			UPDATE big_values SET state = 'used', sweep_after = NULL
			WHERE project_id = $1 AND id = ANY($4::uuid[])
			RETURNING id
		)
		INSERT INTO big_value_refs (project_id, owner_kind, owner_id, value_id)
		SELECT $1, o.kind, o.id, o.value_id
		FROM unnest($2::text[], $3::uuid[], $4::uuid[]) AS o(kind, id, value_id)
		JOIN taken ON taken.id = o.value_id
		ON CONFLICT DO NOTHING`, projectID, kinds, owners, ids); err != nil {
		return fmt.Errorf("take big values: %w", err)
	}
	return nil
}

// lockValueTakes locks the values of takes and refuses one that its From may not read or whose reference is not
// the stored one. The lock holds off a sweep and the delete of another owner, as in lockBigValues.
func lockValueTakes(ctx context.Context, tx DBTX, projectID string, takes []ValueTake, ids, fromKinds, fromIDs []string) error {
	rows, err := tx.Query(ctx, `
		SELECT t.n, v.size_bytes, v.sha256
		FROM unnest($2::uuid[], $3::text[], $4::uuid[]) WITH ORDINALITY AS t(value_id, from_kind, from_id, n)
		JOIN big_values v ON v.id = t.value_id
		WHERE v.project_id = $1 AND v.state IN ('stored', 'used') AND ((t.from_kind = 'run' AND t.from_id = v.run_id) OR EXISTS (
			SELECT 1 FROM big_value_refs x
			WHERE x.project_id = v.project_id AND x.owner_kind = t.from_kind AND x.owner_id = t.from_id AND x.value_id = v.id))
		ORDER BY v.id
		FOR UPDATE OF v`, projectID, ids, fromKinds, fromIDs)
	if err != nil {
		return fmt.Errorf("lock big values: %w", err)
	}
	defer rows.Close()
	found := make([]*domain.ValueRef, len(takes))
	for rows.Next() {
		var at, size int64
		var sum []byte
		if err := rows.Scan(&at, &size, &sum); err != nil {
			return fmt.Errorf("scan big value: %w", err)
		}
		found[at-1] = &domain.ValueRef{Key: takes[at-1].Ref.Key, Size: size, SHA256: hex.EncodeToString(sum)}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("lock big values: %w", err)
	}
	for i, stored := range found {
		if stored == nil {
			return BigValueNotFound(takes[i].Ref.Key)
		}
		if *stored != takes[i].Ref {
			return &BigValueIntegrityError{Key: takes[i].Ref.Key, Problem: BigValueBadReference}
		}
	}
	return nil
}

// StepValueOwner is a step run of a pipeline, or an undo step, as the owner of its output.
func StepValueOwner(projectID, id string) ValueOwner {
	return ValueOwner{ProjectID: projectID, Kind: ValueOwnerStep, ID: id}
}

// valueRefText is a reference as the JSON its column holds, or nil for none.
func valueRefText(ref *domain.ValueRef) *string {
	if ref == nil {
		return nil
	}
	// A struct of two strings and a number always marshals.
	encoded, _ := json.Marshal(ref) //nolint:errchkjson // See above.
	return new(string(encoded))
}

func bigValueIDs(projectID string, refs []domain.ValueRef) ([]string, error) {
	ids := make([]string, len(refs))
	for i, ref := range refs {
		id, err := BigValueID(projectID, ref.Key)
		if err != nil {
			return nil, err
		}
		ids[i] = id
	}
	return ids, nil
}

// lockBigValues locks the values in reach of the owners and returns what was stored, by value id.
//
// The lock holds off a sweep and the delete of another owner until the caller's
// transaction ends. A sweep that was first has committed state deleting, which this
// reads once it has the lock.
func lockBigValues(ctx context.Context, tx DBTX, projectID string, ids, kinds, ownerIDs []string) (map[string]domain.ValueRef, error) {
	rows, err := tx.Query(ctx, `
		SELECT v.id::text, v.size_bytes, v.sha256 FROM big_values v
		WHERE v.project_id = $1 AND v.id = ANY($2::uuid[]) AND v.state IN ('stored', 'used') AND `+bigValueReach("v", "$3", "$4")+`
		ORDER BY v.id
		FOR UPDATE OF v`, projectID, ids, kinds, ownerIDs)
	if err != nil {
		return nil, fmt.Errorf("lock big values: %w", err)
	}
	defer rows.Close()
	found := make(map[string]domain.ValueRef, len(ids))
	for rows.Next() {
		var id string
		var size int64
		var sum []byte
		if err := rows.Scan(&id, &size, &sum); err != nil {
			return nil, fmt.Errorf("scan big value: %w", err)
		}
		found[id] = domain.ValueRef{Key: BigValueKey(projectID, id), Size: size, SHA256: hex.EncodeToString(sum)}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock big values: %w", err)
	}
	return found, nil
}

// releaseBigValues returns expressions that take away the references of deleted
// owners, for the statement that deletes them. deleted names the expression that
// returns the deleted rows, with project_id and id. They add an index lookup for
// each owner and no statement, and write nothing for one without a value.
//
// The values are only marked: whether this owner was the last one is for the sweep
// to find, under the lock of the value (specs/bigvalue). sweep_after is not before
// upload_ends_at, so bytes that arrive late never outlive the delete.
func releaseBigValues(deleted string, kind ValueOwnerKind) string {
	return `gone_value_refs AS (
	DELETE FROM big_value_refs x USING ` + deleted + ` g
	WHERE x.project_id = g.project_id AND x.owner_kind = '` + string(kind) + `' AND x.owner_id = g.id
	RETURNING x.project_id, x.value_id
),
released_values AS (
	UPDATE big_values v SET state = 'stored', sweep_after = GREATEST(now(), v.upload_ends_at)
	FROM (
		SELECT b.id FROM big_values b
		JOIN (SELECT DISTINCT project_id, value_id FROM gone_value_refs) x ON b.project_id = x.project_id AND b.id = x.value_id
		WHERE b.state IN ('stored', 'used')
		ORDER BY b.id
		FOR UPDATE OF b
	) l
	WHERE v.id = l.id
),
`
}

// ReleaseBigValues takes away the references of owners that tx deletes, all of one
// kind and project. It is for owners whose delete is not one statement that can hold
// releaseBigValues itself.
func ReleaseBigValues(ctx context.Context, tx DBTX, owners ...ValueOwner) error {
	if len(owners) == 0 {
		return nil
	}
	ids := make([]string, len(owners))
	for i, owner := range owners {
		if err := owner.Check(); err != nil {
			return err
		}
		if owner.ProjectID != owners[0].ProjectID || owner.Kind != owners[0].Kind {
			return ErrInvalidValueOwner
		}
		ids[i] = owner.ID
	}
	if _, err := tx.Exec(ctx, `
WITH gone AS (SELECT $1::uuid AS project_id, unnest($2::uuid[]) AS id),
`+strings.TrimSuffix(releaseBigValues("gone", owners[0].Kind), ",\n")+`
SELECT 1`, owners[0].ProjectID, ids); err != nil {
		return fmt.Errorf("release big values: %w", err)
	}
	return nil
}

// purgeBigValues releases the values of a project that is being purged. Their rows
// stay until the sweep has deleted the objects, also after the project's own row
// is gone.
func purgeBigValues(ctx context.Context, q *Queries, projectID string, limit int64) (deleted int64, more bool, err error) {
	tag, err := q.db.Exec(ctx, `
		WITH locked AS (
			SELECT id FROM big_values
			WHERE id = ANY(ARRAY(
				SELECT id FROM big_values
				WHERE project_id = $1 AND state IN ('stored', 'used')
				  AND (sweep_after IS NULL OR sweep_after > GREATEST(now(), upload_ends_at))
				LIMIT $2
			)) AND project_id = $1 AND state IN ('stored', 'used')
			ORDER BY id
			FOR UPDATE
		),
		gone AS (DELETE FROM big_value_refs x USING locked WHERE x.project_id = $1 AND x.value_id = locked.id)
		UPDATE big_values v SET state = 'stored', sweep_after = GREATEST(now(), v.upload_ends_at)
		FROM locked WHERE v.project_id = $1 AND v.id = locked.id`, projectID, limit)
	if err != nil {
		return 0, false, fmt.Errorf("release big values of project: %w", err)
	}
	return tag.RowsAffected(), tag.RowsAffected() >= limit, nil
}

// attachRunPayload gives a run that the caller's transaction just created the
// value it refers to as its payload. The value was uploaded for the run itself, or
// belongs to the run it was made from.
func attachRunPayload(ctx context.Context, tx DBTX, run *domain.JobRun) error {
	owner := RunValueOwner(run.ProjectID, strings.ToLower(run.ID))
	from := []ValueOwner{owner}
	for _, id := range []string{run.ReplayOfRunID, run.ParentRunID, run.ContinuationOf} {
		if id != "" {
			from = append(from, RunValueOwner(run.ProjectID, strings.ToLower(id)))
		}
	}
	if err := TakeBigValues(ctx, tx, owner, from, *run.PayloadRef); err != nil {
		return fmt.Errorf("take payload of run: %w", err)
	}
	encoded, err := json.Marshal(run.PayloadRef)
	if err != nil {
		return fmt.Errorf("marshal payload reference: %w", err)
	}
	// run-kinds: job, workflow, agent, external. The transaction just created the run it names.
	if _, err := tx.Exec(ctx, `UPDATE runs SET payload_ref = $2::jsonb WHERE id = $1::uuid`, run.ID, encoded); err != nil {
		return fmt.Errorf("save payload reference: %w", err)
	}
	return nil
}

// TakeRunResult makes a run the owner of the value it gives as its result, before
// the move that ends the run writes the reference. The run uploaded the value with its
// run token, or refers to it already. The share lock makes a run that is being
// deleted, or is gone, take nothing.
func TakeRunResult(ctx context.Context, db TxBeginner, run ValueOwner, ref domain.ValueRef) error {
	if err := run.Check(); err != nil {
		return err
	}
	if run.Kind != ValueOwnerRun {
		return ErrInvalidValueOwner
	}
	return pgx.BeginFunc(ProjectScopedContext(ctx, run.ProjectID), db, func(tx pgx.Tx) error {
		var one int
		// run-kinds: job, workflow, agent, external. The claim of the caller names the run.
		err := tx.QueryRow(ctx, `SELECT 1 FROM runs WHERE id = $1::uuid AND project_id = $2::uuid FOR KEY SHARE`,
			run.ID, run.ProjectID).Scan(&one)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRunNotFound
		}
		if err != nil {
			return fmt.Errorf("lock run of big value: %w", err)
		}
		return TakeBigValues(ctx, tx, run, []ValueOwner{run}, ref)
	})
}

// BigValueReservation is an upload that is about to start.
type BigValueReservation struct {
	ID     string
	Run    ValueOwner
	Size   int64
	SHA256 []byte
	// Grace is how long the value is kept without an owner, and UploadEnds how long
	// object storage can still take the upload.
	Grace      time.Duration
	UploadEnds time.Duration
	MaxUploads int
	MaxBytes   int64
}

// ReserveBigValue commits the row of an upload, or returns a *BigValueLimitError.
// The lock makes the reservations of one run count one after another, each in a
// statement that sees the ones before it.
func ReserveBigValue(ctx context.Context, db TxBeginner, r BigValueReservation) error {
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('big-value-uploads:' || $1::text, 0))`, r.Run.ID); err != nil {
			return fmt.Errorf("lock uploads of run: %w", err)
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO big_values (id, project_id, run_id, size_bytes, sha256, state, sweep_after, upload_ends_at)
			SELECT $1, $2, $3, $4::bigint, $5, 'uploading',
			       clock_timestamp() + $6::bigint * interval '1 microsecond', clock_timestamp() + $7::bigint * interval '1 microsecond'
			FROM (SELECT count(*) AS uploads, COALESCE(sum(size_bytes), 0) AS bytes FROM big_values WHERE project_id = $2 AND run_id = $3) u
			WHERE u.uploads < $8 AND u.bytes + $4::bigint <= $9`,
			r.ID, r.Run.ProjectID, r.Run.ID, r.Size, r.SHA256, r.Grace.Microseconds(), r.UploadEnds.Microseconds(), r.MaxUploads, r.MaxBytes)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return &BigValueLimitError{MaxUploads: r.MaxUploads, MaxBytes: r.MaxBytes}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("reserve big value: %w", err)
	}
	return nil
}

// ClaimedBigValue is a value in state deleting under the lease of one sweep.
type ClaimedBigValue struct {
	ProjectID string
	ID        string
}

// ClaimDueBigValues moves up to limit due values without an owner to state deleting
// for the length of lease, and those with one back to used, in one committed
// transaction. due counts both. It spans projects, so ctx carries a platform scope.
//
// It takes two statements. The first reads without a lock, locks what it found in
// id order, and checks sweep_after again: a value that an owner took meanwhile has
// none and is left out. The second looks for owners. Nobody can take or release a
// value while its row is locked, and a new statement sees everything that committed
// before the lock was given, which the first one would not.
func ClaimDueBigValues(ctx context.Context, db TxBeginner, limit int, lease time.Duration) (claimed []ClaimedBigValue, due int, err error) {
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id::text FROM big_values
			WHERE id = ANY(ARRAY(
				SELECT d.id FROM big_values d WHERE d.sweep_after <= now() ORDER BY d.sweep_after LIMIT $1
			)) AND sweep_after <= now()
			ORDER BY id
			FOR UPDATE`, limit)
		if err != nil {
			return fmt.Errorf("lock due values: %w", err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("lock due values: %w", err)
		}
		due = len(ids)
		if due == 0 {
			return nil
		}
		rows, err = tx.Query(ctx, `
			WITH looked AS (
				SELECT v.id, NOT EXISTS (
					SELECT 1 FROM big_value_refs x WHERE x.project_id = v.project_id AND x.value_id = v.id) AS free
				FROM big_values v WHERE v.id = ANY($1::uuid[])
			),
			marked AS (
				UPDATE big_values v
				SET state = CASE WHEN l.free THEN 'deleting' ELSE 'used' END,
				    sweep_after = CASE WHEN l.free THEN now() + $2::bigint * interval '1 microsecond' END
				FROM looked l WHERE v.id = l.id
				RETURNING v.project_id, v.id, l.free
			)
			SELECT project_id::text, id::text FROM marked WHERE free`, ids, lease.Microseconds())
		if err != nil {
			return fmt.Errorf("mark due values: %w", err)
		}
		claimed, err = pgx.CollectRows(rows, pgx.RowToStructByPos[ClaimedBigValue])
		if err != nil {
			return fmt.Errorf("mark due values: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, 0, fmt.Errorf("claim big values: %w", err)
	}
	return claimed, due, nil
}
