// Package bigvalue keeps the payloads and results that are too large for a
// database row. It owns the object in object storage and the big_values row that
// follows the object from before its upload until after its delete.
package bigvalue

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/domain"
	"strait/internal/store"
)

// The defaults of Options.
const (
	DefaultGrace          = 24 * time.Hour
	DefaultUploadTimeout  = 5 * time.Minute
	DefaultRunUploads     = 200
	DefaultRunUploadBytes = 500 << 20
)

// requestTail is how long after it was signed object storage may still accept
// an upload request. S3 refuses one that is more than 15 minutes old.
const requestTail = 15 * time.Minute

var (
	errGraceTooShort = fmt.Errorf("grace period must be longer than the upload timeout by at least %s", requestTail)
	errNegativeLimit = errors.New("the limits of big values must not be negative")
	errNoDatabase    = errors.New("big values need a database")
	errRunUploads    = errors.New("big values are uploaded by a run")
)

// Owner is a row that refers to a value: a run, a step or an event. Every read
// and every reference is bound to one, so a reference of one project or run gives
// nothing of another.
type Owner = store.ValueOwner

// Run is the owner of the payload and the result of a run. A run also uploads
// the values that its steps and events refer to.
func Run(projectID, runID string) Owner { return store.RunValueOwner(projectID, runID) }

// Step is a saved step of a run.
func Step(projectID, stepID string) Owner {
	return Owner{ProjectID: projectID, Kind: store.ValueOwnerStep, ID: stepID}
}

// Event is an event with a large payload.
func Event(projectID, eventID string) Owner {
	return Owner{ProjectID: projectID, Kind: store.ValueOwnerEvent, ID: eventID}
}

// Options are the limits of a Values. A zero field takes its default.
type Options struct {
	// Grace is how long an upload that nothing refers to is kept. New refuses less
	// than UploadTimeout plus 15 minutes.
	Grace time.Duration
	// UploadTimeout ends an upload that is too slow.
	UploadTimeout time.Duration
	// RunUploads and RunUploadBytes are how many values, and bytes of them, one run
	// may have uploaded at a time. A value counts until it is deleted.
	RunUploads     int
	RunUploadBytes int64
}

// DB is the database, normally a store.ScopedPool.
type DB interface {
	store.DBTX
	store.TxBeginner
}

// Values stores, reads and deletes big values. It is safe for concurrent use.
type Values struct {
	db      DB
	objects Objects
	opts    Options
}

// New returns Values over db and objects. With nil objects every method that
// needs object storage fails with store.ErrBlobStoreNotConfigured.
func New(db DB, objects Objects, opts Options) (*Values, error) {
	if db == nil {
		return nil, errNoDatabase
	}
	if opts.Grace < 0 || opts.UploadTimeout < 0 || opts.RunUploads < 0 || opts.RunUploadBytes < 0 {
		return nil, errNegativeLimit
	}
	if opts.Grace == 0 {
		opts.Grace = DefaultGrace
	}
	if opts.UploadTimeout == 0 {
		opts.UploadTimeout = DefaultUploadTimeout
	}
	if opts.RunUploads == 0 {
		opts.RunUploads = DefaultRunUploads
	}
	if opts.RunUploadBytes == 0 {
		opts.RunUploadBytes = DefaultRunUploadBytes
	}
	if opts.Grace < opts.UploadTimeout+requestTail {
		return nil, errGraceTooShort
	}
	return &Values{db: db, objects: objects, opts: opts}, nil
}

// Configured reports whether there is object storage.
func (v *Values) Configured() bool { return v != nil && v.objects != nil }

// Put streams body to object storage for run, which is a Run owner, and returns
// the reference to it. The object is refused, and no reference exists, unless body
// has exactly the declared size in bytes and lowercase hex SHA-256. Nothing refers
// to the value yet: pass the reference to Use in the transaction that stores it,
// within the grace period.
//
// Do not call Put inside a transaction: its reservation must be committed before
// the first byte is sent. After an error, body may still be read for a moment, as
// with an http.Request.
//
// A wrong size or hash is a *store.BigValueIntegrityError, a size over the cap a
// *domain.PayloadTooLargeError, and a run over its limits a
// *store.BigValueLimitError. A *store.BigValueUnavailableError is a failure of object
// storage, so the same upload may work later.
func (v *Values) Put(ctx context.Context, run Owner, size int64, hash string, body io.Reader) (domain.ValueRef, error) {
	if err := run.Check(); err != nil {
		return domain.ValueRef{}, err
	}
	if run.Kind != store.ValueOwnerRun {
		return domain.ValueRef{}, errRunUploads
	}
	if err := domain.CheckValueSize(size); err != nil {
		return domain.ValueRef{}, err
	}
	sum, ok := parseSHA256(hash)
	if !ok || size < 1 {
		return domain.ValueRef{}, store.ErrInvalidBigValue
	}
	if !v.Configured() {
		return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
	}
	id, err := uuid.NewV7()
	if err != nil {
		return domain.ValueRef{}, fmt.Errorf("new big value id: %w", err)
	}

	ctx, span := otel.Tracer("strait").Start(ctx, "bigvalue.Put")
	defer span.End()
	span.SetAttributes(attribute.Int64("value.size", size))

	// The clock of the timeout starts before the one of upload_ends_at.
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(ctx, run.ProjectID), v.opts.UploadTimeout)
	defer cancel()

	ref := domain.ValueRef{Key: store.BigValueKey(run.ProjectID, id.String()), Size: size, SHA256: hash}
	if err := v.reserve(ctx, run, id.String(), size, sum); err != nil {
		span.RecordError(err)
		return domain.ValueRef{}, err
	}
	if err := v.send(ctx, ref, body); err != nil {
		span.RecordError(err)
		return domain.ValueRef{}, err
	}
	if err := v.markStored(ctx, run, id.String()); err != nil {
		span.RecordError(err)
		return domain.ValueRef{}, err
	}
	return ref, nil
}

// Use makes owner refer to the values. Call it with the transaction that writes
// the references into the owner's row, once for all of them. from is who the
// references come from: the run that uploaded them, or another owner. See
// store.TakeBigValues for what is refused.
func (v *Values) Use(ctx context.Context, tx store.DBTX, owner, from Owner, refs ...domain.ValueRef) error {
	return store.TakeBigValues(ctx, tx, owner, []Owner{from}, refs...)
}

// Release takes away the references of owners that tx deletes, all of one kind and
// project. The delete of the last owner of a value lets the next sweep delete the
// object. The statement that deletes runs does this itself.
func (v *Values) Release(ctx context.Context, tx store.DBTX, owners ...Owner) error {
	return store.ReleaseBigValues(ctx, tx, owners...)
}

// Resolve returns the reference of the value under key, with the size and hash
// that were stored, or a *store.BigValueUnavailableError that wraps
// store.ErrBlobNotFound when reader has no such value. A reader has what it refers
// to, and a run also what it uploaded.
func (v *Values) Resolve(ctx context.Context, reader Owner, key string) (domain.ValueRef, error) {
	if !v.Configured() {
		return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
	}
	return store.LookupBigValue(store.ProjectScopedContext(ctx, reader.ProjectID), v.db, reader, key)
}

// Open returns the bytes of a value as a stream. The reader checks the size and
// the hash as it goes and holds the last bytes back until both match, so a
// caller that reads to io.EOF has the value that was stored, and one that gets a
// *store.BigValueIntegrityError never had all of a wrong one. The caller closes
// the reader.
func (v *Values) Open(ctx context.Context, reader Owner, ref domain.ValueRef) (io.ReadCloser, error) {
	stored, err := v.Resolve(ctx, reader, ref.Key)
	if err != nil {
		return nil, err
	}
	if stored != ref {
		return nil, &store.BigValueIntegrityError{Key: ref.Key, Problem: store.BigValueBadReference}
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

// Load returns all bytes of a value, at most domain.MaxValueSize of them.
func (v *Values) Load(ctx context.Context, reader Owner, ref domain.ValueRef) (data []byte, err error) {
	body, err := v.Open(ctx, reader, ref)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := body.Close(); closeErr != nil && err == nil {
			data, err = nil, &store.BigValueUnavailableError{Key: ref.Key, Err: closeErr}
		}
	}()
	data = make([]byte, ref.Size)
	if _, err := io.ReadFull(body, data); err != nil {
		return nil, fmt.Errorf("load big value: %w", err)
	}
	return data, nil
}

// Save stores bytes the server already holds as a value of run, with the errors of
// Put.
func (v *Values) Save(ctx context.Context, run Owner, data []byte) (domain.ValueRef, error) {
	if !v.Configured() {
		return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
	}
	sum := sha256.Sum256(data)
	return v.Put(ctx, run, int64(len(data)), hex.EncodeToString(sum[:]), bytes.NewReader(data))
}

// TakeResult makes a run the owner of a value it uploaded, or already refers to,
// before the run ends with the value as its result. Taking it twice is fine.
func (v *Values) TakeResult(ctx context.Context, run Owner, ref domain.ValueRef) error {
	if !v.Configured() {
		return store.ErrBlobStoreNotConfigured
	}
	return store.TakeRunResult(ctx, v.db, run, ref)
}

// Copy gives run, which may be of another project and may not exist yet, a value
// of its own with the bytes of a value of from. The delete of either one leaves the
// other alone. It is an upload of run, with the errors of Open and Put.
func (v *Values) Copy(ctx context.Context, from, run Owner, ref domain.ValueRef) (domain.ValueRef, error) {
	body, err := v.Open(ctx, from, ref)
	if err != nil {
		return domain.ValueRef{}, err
	}
	copied, err := v.Put(ctx, run, ref.Size, ref.SHA256, body)
	if closeErr := body.Close(); err == nil && closeErr != nil {
		return domain.ValueRef{}, &store.BigValueUnavailableError{Key: ref.Key, Err: closeErr}
	}
	return copied, err
}

// send uploads the checked body. A failed upload leaves its reservation to the
// sweep: the request may have reached storage even though its answer did not.
func (v *Values) send(ctx context.Context, ref domain.ValueRef, body io.Reader) error {
	checked, err := newCheckedReader(body, ref, func(err error) error {
		return fmt.Errorf("read big value: %w", err)
	})
	if err != nil {
		return err
	}
	putErr := v.objects.Put(ctx, ref, checked)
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

// reserve commits the row of the upload, before the first byte is sent.
func (v *Values) reserve(ctx context.Context, run Owner, id string, size int64, sum []byte) error {
	return store.ReserveBigValue(ctx, v.db, store.BigValueReservation{
		ID: id, Run: run, Size: size, SHA256: sum,
		Grace: v.opts.Grace, UploadEnds: v.opts.UploadTimeout + requestTail,
		MaxUploads: v.opts.RunUploads, MaxBytes: v.opts.RunUploadBytes,
	})
}

// markStored makes the value readable. The grace period starts again, so the
// caller has all of it to store the reference.
func (v *Values) markStored(ctx context.Context, run Owner, id string) error {
	tag, err := v.db.Exec(ctx, `
		UPDATE big_values
		SET state = 'stored', sweep_after = now() + $4::bigint * interval '1 microsecond'
		WHERE project_id = $1 AND run_id = $2 AND id = $3 AND state = 'uploading'`,
		run.ProjectID, run.ID, id, v.opts.Grace.Microseconds())
	if err != nil {
		return fmt.Errorf("mark big value stored: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return store.ErrBigValueExpired
	}
	return nil
}

type valueReader struct {
	*checkedReader
	io.Closer
}
