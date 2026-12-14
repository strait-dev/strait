// Package bigvalue keeps the payloads and results that are too large for a
// database row. It owns the object in object storage and the big_values row that
// follows the object from before its upload until after its delete.
package bigvalue

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/domain"
	"strait/internal/store"
)

// The defaults of Options.
const (
	DefaultGrace         = 24 * time.Hour
	DefaultUploadTimeout = 5 * time.Minute
)

// requestTail is how long after it was signed object storage may still accept
// an upload request. S3 refuses one that is more than 15 minutes old.
const requestTail = 15 * time.Minute

var (
	// ErrInvalidOwner means a project or run id is not a canonical UUID.
	ErrInvalidOwner = errors.New("big value needs a project id and a run id")
	// ErrInvalidUpload means the declared size or hash of an upload is malformed.
	ErrInvalidUpload = errors.New("big value needs a size of at least one byte and a lowercase hex SHA-256")
	// ErrUploadExpired means the upload took longer than the grace period and a
	// sweep has taken its reservation. Nothing is left of it; upload again.
	ErrUploadExpired = errors.New("big value upload expired")

	errGraceTooShort = fmt.Errorf("grace period must be longer than the upload timeout by at least %s", requestTail)
	errNegativeTime  = errors.New("grace period and upload timeout must not be negative")
	errNoDatabase    = errors.New("big values need a database")
)

// Owner is the run a value belongs to. Every key and every statement is bound
// to both ids, so a reference of one project or run reads nothing of another.
type Owner struct {
	ProjectID string
	RunID     string
}

func (o Owner) check() error {
	if !isCanonicalUUID(o.ProjectID) || !isCanonicalUUID(o.RunID) {
		return ErrInvalidOwner
	}
	return nil
}

// Upload declares a value before its bytes arrive.
type Upload struct {
	// Size is the exact number of bytes.
	Size int64
	// SHA256 is the lowercase hex hash of the bytes.
	SHA256 string
	// RetentionDays, when above zero, tags the object retention=<days> for a
	// lifecycle rule of the bucket. Not every S3-compatible store accepts tags.
	RetentionDays int
}

// Options are the time limits of a Values. A zero field takes its default.
type Options struct {
	// Grace is how long an upload that nothing refers to is kept. It is longer
	// than any upload request can live, so a sweep never races the arrival of an
	// object: New refuses less than UploadTimeout plus 15 minutes.
	Grace time.Duration
	// UploadTimeout ends an upload that is too slow.
	UploadTimeout time.Duration
}

// Values stores, reads and deletes big values. It is safe for concurrent use.
type Values struct {
	db            store.DBTX
	objects       Objects
	grace         time.Duration
	uploadTimeout time.Duration
}

// New returns Values over db, normally a store.ScopedPool, and objects. With nil
// objects every method that needs object storage fails with
// store.ErrBlobStoreNotConfigured.
func New(db store.DBTX, objects Objects, opts Options) (*Values, error) {
	if db == nil {
		return nil, errNoDatabase
	}
	if opts.Grace < 0 || opts.UploadTimeout < 0 {
		return nil, errNegativeTime
	}
	if opts.Grace == 0 {
		opts.Grace = DefaultGrace
	}
	if opts.UploadTimeout == 0 {
		opts.UploadTimeout = DefaultUploadTimeout
	}
	if opts.Grace < opts.UploadTimeout+requestTail {
		return nil, errGraceTooShort
	}
	return &Values{db: db, objects: objects, grace: opts.Grace, uploadTimeout: opts.UploadTimeout}, nil
}

// Put streams body to object storage and returns the reference to it. The
// object is refused, and no reference exists, unless body has exactly the
// declared size and hash. Nothing refers to the value yet: pass the reference to
// Use in the transaction that stores it, within the grace period.
//
// Do not call Put inside a transaction: its reservation must be committed before
// the first byte is sent. After an error, body may still be read for a moment, as
// with an http.Request.
//
// A wrong size or hash is a *store.BigValueIntegrityError and a size over the
// cap a *domain.PayloadTooLargeError. A *store.BigValueUnavailableError is a
// failure of object storage, so the same upload may work later.
func (v *Values) Put(ctx context.Context, owner Owner, upload Upload, body io.Reader) (domain.ValueRef, error) {
	if err := owner.check(); err != nil {
		return domain.ValueRef{}, err
	}
	if err := domain.CheckValueSize(upload.Size); err != nil {
		return domain.ValueRef{}, err
	}
	sum, ok := parseSHA256(upload.SHA256)
	if !ok || upload.Size < 1 {
		return domain.ValueRef{}, ErrInvalidUpload
	}
	if v.objects == nil {
		return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
	}
	id, err := uuid.NewV7()
	if err != nil {
		return domain.ValueRef{}, fmt.Errorf("new big value id: %w", err)
	}

	ctx, span := otel.Tracer("strait").Start(ctx, "bigvalue.Put")
	defer span.End()
	span.SetAttributes(attribute.Int64("value.size", upload.Size))

	// The clock of the timeout starts before the one of the grace period.
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(ctx, owner.ProjectID), v.uploadTimeout)
	defer cancel()

	ref := domain.ValueRef{Key: objectKey(owner.ProjectID, id.String()), Size: upload.Size, SHA256: upload.SHA256}
	if err := v.reserve(ctx, owner, id.String(), upload.Size, sum); err != nil {
		span.RecordError(err)
		return domain.ValueRef{}, err
	}
	if err := v.send(ctx, ref, upload.RetentionDays, body); err != nil {
		span.RecordError(err)
		return domain.ValueRef{}, err
	}
	if err := v.markStored(ctx, owner, id.String()); err != nil {
		span.RecordError(err)
		return domain.ValueRef{}, err
	}
	return ref, nil
}

// Use marks the values as referred to by owner's run. Call it with the
// transaction that writes the references, before they are written, once for all
// of them. After the commit the values stay until Release; after a rollback they
// are unused uploads again.
//
// It refuses all of them when one is unknown, expired, of another project or run
// (a *store.BigValueUnavailableError that wraps store.ErrBlobNotFound), or has
// another size or hash than was stored (a *store.BigValueIntegrityError). The
// transaction stays usable. Using a value of the same run twice is fine, so a
// repeated save succeeds.
func (v *Values) Use(ctx context.Context, tx store.DBTX, owner Owner, refs ...domain.ValueRef) error {
	if err := owner.check(); err != nil {
		return err
	}
	if len(refs) == 0 {
		return nil
	}
	ids := make([]string, len(refs))
	for i, ref := range refs {
		id, err := idOf(owner.ProjectID, ref.Key)
		if err != nil {
			return err
		}
		ids[i] = id
	}

	// The lock holds off a sweep until the caller's transaction ends. A sweep that
	// was first has committed state deleting, which this reads once it has the lock.
	found, err := lockValues(ctx, tx, owner, ids)
	if err != nil {
		return err
	}
	for i, ref := range refs {
		row, ok := found[ids[i]]
		if !ok || !row.readable() {
			return notFound(ref.Key)
		}
		if row.ref(owner.ProjectID, ids[i]) != ref {
			return &store.BigValueIntegrityError{Key: ref.Key, Problem: store.BigValueBadReference}
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE big_values SET state = 'used', sweep_after = NULL
		WHERE project_id = $1 AND run_id = $2 AND id = ANY($3::uuid[]) AND state = 'stored'`,
		owner.ProjectID, owner.RunID, ids); err != nil {
		return fmt.Errorf("use big values: %w", err)
	}
	return nil
}

func lockValues(ctx context.Context, tx store.DBTX, owner Owner, ids []string) (map[string]valueRow, error) {
	rows, err := tx.Query(ctx, `
		SELECT id::text, state, size_bytes, sha256 FROM big_values
		WHERE project_id = $1 AND run_id = $2 AND id = ANY($3::uuid[])
		ORDER BY id
		FOR UPDATE`, owner.ProjectID, owner.RunID, ids)
	if err != nil {
		return nil, fmt.Errorf("lock big values: %w", err)
	}
	defer rows.Close()
	found := make(map[string]valueRow, len(ids))
	for rows.Next() {
		var id string
		var row valueRow
		if err := rows.Scan(&id, &row.state, &row.size, &row.sum); err != nil {
			return nil, fmt.Errorf("scan big value: %w", err)
		}
		found[id] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock big values: %w", err)
	}
	return found, nil
}

// Resolve returns the reference of the value under key, with the size and hash
// that were stored, or a *store.BigValueUnavailableError that wraps
// store.ErrBlobNotFound when owner has no such value.
func (v *Values) Resolve(ctx context.Context, owner Owner, key string) (domain.ValueRef, error) {
	if err := owner.check(); err != nil {
		return domain.ValueRef{}, err
	}
	id, err := idOf(owner.ProjectID, key)
	if err != nil {
		return domain.ValueRef{}, err
	}
	var row valueRow
	err = v.db.QueryRow(store.ProjectScopedContext(ctx, owner.ProjectID), `
		SELECT state, size_bytes, sha256 FROM big_values
		WHERE project_id = $1 AND run_id = $2 AND id = $3`,
		owner.ProjectID, owner.RunID, id).Scan(&row.state, &row.size, &row.sum)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return domain.ValueRef{}, notFound(key)
	case err != nil:
		return domain.ValueRef{}, fmt.Errorf("resolve big value: %w", err)
	case !row.readable():
		return domain.ValueRef{}, notFound(key)
	default:
		return row.ref(owner.ProjectID, id), nil
	}
}

// Open returns the bytes of a value as a stream. The reader checks the size and
// the hash as it goes and holds the last bytes back until both match, so a
// caller that reads to io.EOF has the value that was stored, and one that gets a
// *store.BigValueIntegrityError never had all of a wrong one. The caller closes
// the reader.
func (v *Values) Open(ctx context.Context, owner Owner, ref domain.ValueRef) (io.ReadCloser, error) {
	stored, err := v.Resolve(ctx, owner, ref.Key)
	if err != nil {
		return nil, err
	}
	if stored != ref {
		return nil, &store.BigValueIntegrityError{Key: ref.Key, Problem: store.BigValueBadReference}
	}
	if v.objects == nil {
		return nil, &store.BigValueUnavailableError{Key: ref.Key, Err: store.ErrBlobStoreNotConfigured}
	}
	body, err := v.objects.Open(ctx, ref.Key)
	if err != nil {
		return nil, &store.BigValueUnavailableError{Key: ref.Key, Err: err}
	}
	checked, err := newCheckedReader(body, stored, func(err error) error {
		return &store.BigValueUnavailableError{Key: ref.Key, Err: err}
	})
	if err != nil {
		return nil, errors.Join(err, body.Close())
	}
	return &valueReader{checkedReader: checked, Closer: body}, nil
}

// send uploads the checked body. A failed upload leaves its reservation to the
// sweep: the request may have reached storage even though its answer did not.
func (v *Values) send(ctx context.Context, ref domain.ValueRef, retentionDays int, body io.Reader) error {
	checked, err := newCheckedReader(body, ref, func(err error) error {
		return fmt.Errorf("read big value: %w", err)
	})
	if err != nil {
		return err
	}
	putErr := v.objects.Put(ctx, ref, retentionDays, checked)
	ended := checked.end()
	switch {
	case errors.Is(ended, io.EOF) && putErr == nil:
		return nil
	case ended != nil && !errors.Is(ended, io.EOF):
		return ended
	case putErr == nil:
		return &store.BigValueUnavailableError{Key: ref.Key, Err: io.ErrShortWrite}
	default:
		return &store.BigValueUnavailableError{Key: ref.Key, Err: putErr}
	}
}

func (v *Values) reserve(ctx context.Context, owner Owner, id string, size int64, sum []byte) error {
	_, err := v.db.Exec(ctx, `
		INSERT INTO big_values (id, project_id, run_id, size_bytes, sha256, state, sweep_after)
		VALUES ($1, $2, $3, $4, $5, 'uploading', now() + $6::bigint * interval '1 microsecond')`,
		id, owner.ProjectID, owner.RunID, size, sum, v.grace.Microseconds())
	if err != nil {
		return fmt.Errorf("reserve big value: %w", err)
	}
	return nil
}

// markStored makes the value readable. The grace period starts again, so the
// caller has all of it to store the reference.
func (v *Values) markStored(ctx context.Context, owner Owner, id string) error {
	tag, err := v.db.Exec(ctx, `
		UPDATE big_values
		SET state = 'stored', sweep_after = now() + $4::bigint * interval '1 microsecond'
		WHERE project_id = $1 AND run_id = $2 AND id = $3 AND state = 'uploading'`,
		owner.ProjectID, owner.RunID, id, v.grace.Microseconds())
	if err != nil {
		return fmt.Errorf("mark big value stored: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrUploadExpired
	}
	return nil
}

type valueReader struct {
	*checkedReader
	io.Closer
}

// valueRow is what the database says about one value.
type valueRow struct {
	state string
	size  int64
	sum   []byte
}

func (r valueRow) readable() bool { return r.state == "stored" || r.state == "used" }

func (r valueRow) ref(projectID, id string) domain.ValueRef {
	return domain.ValueRef{Key: objectKey(projectID, id), Size: r.size, SHA256: hex.EncodeToString(r.sum)}
}

func notFound(key string) error {
	return &store.BigValueUnavailableError{Key: key, Err: store.ErrBlobNotFound}
}

func objectKey(projectID, id string) string { return keyPrefix(projectID) + id }

func keyPrefix(projectID string) string { return "values/" + projectID + "/" }

// idOf returns the id in key. A key of another project is reported as missing,
// so a caller cannot learn whether another project's value exists.
func idOf(projectID, key string) (string, error) {
	id, owned := strings.CutPrefix(key, keyPrefix(projectID))
	if !owned || !isCanonicalUUID(id) {
		return "", notFound(key)
	}
	return id, nil
}

func isCanonicalUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}
