package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/domain"
)

// BlobStore holds the bytes of values that are too large for a database row.
type BlobStore interface {
	// PutBlob stores data under key, tagged retention=<retentionDays> so a
	// lifecycle rule can delete it. It returns nil only once the object is
	// stored.
	PutBlob(ctx context.Context, key string, data []byte, retentionDays int) error
	// OpenBlob returns the bytes under key, or an error wrapping
	// ErrBlobNotFound when there is no object. The caller closes the reader.
	OpenBlob(ctx context.Context, key string) (io.ReadCloser, error)
}

var (
	// ErrBlobNotFound means object storage holds nothing under the key.
	ErrBlobNotFound = errors.New("blob not found")
	// ErrBlobStoreNotConfigured means a value needs object storage and the
	// server has none.
	ErrBlobStoreNotConfigured = errors.New("object storage is not configured")

	errBigValueProjectID = errors.New("big value scope needs a project id")
	errBigValueRetention = errors.New("big value scope needs a retention of at least one day")
)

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

// BigValueScope says who a value belongs to and how long it is kept.
type BigValueScope struct {
	// ProjectID owns the value. It is part of the object key, and a read for
	// another project does not reach the object.
	ProjectID string
	// RetentionDays is the project's retention for the row that will hold the
	// value.
	RetentionDays int
}

// BigValues places payloads and results: inline in the row up to
// domain.InlineValueLimit, in object storage above it, and nowhere above
// domain.MaxValueSize.
type BigValues struct {
	blobs BlobStore
}

// NewBigValues returns a helper over blobs. With a nil blobs, values that fit in
// a row still work and larger ones fail with ErrBlobStoreNotConfigured.
func NewBigValues(blobs BlobStore) *BigValues {
	return &BigValues{blobs: blobs}
}

// Put returns what the row should hold for value. A value too large for the row
// is uploaded before Put returns, so a reference never exists without its
// object. Call Put before opening the transaction that writes the row: an upload
// must not hold a transaction open, and a transaction that rolls back leaves
// only an unreferenced object, which the retention tag expires.
//
// A value bound for a jsonb column must already be valid JSON.
func (b *BigValues) Put(ctx context.Context, scope BigValueScope, value []byte) (domain.StoredValue, error) {
	prefix, err := bigValueKeyPrefix(scope.ProjectID)
	if err != nil {
		return domain.StoredValue{}, err
	}
	if scope.RetentionDays < 1 {
		return domain.StoredValue{}, errBigValueRetention
	}
	id, err := uuid.NewV7()
	if err != nil {
		return domain.StoredValue{}, fmt.Errorf("new value key: %w", err)
	}
	placed, err := domain.PlaceValue(value, prefix+id.String())
	if err != nil {
		return domain.StoredValue{}, fmt.Errorf("place value: %w", err)
	}
	if placed.Ref == nil {
		return placed, nil
	}
	if b.blobs == nil {
		return domain.StoredValue{}, fmt.Errorf("store %d byte value: %w", placed.Ref.Size, ErrBlobStoreNotConfigured)
	}

	ctx, span := otel.Tracer("strait").Start(ctx, "store.BigValuePut")
	defer span.End()
	span.SetAttributes(attribute.Int64("value.size", placed.Ref.Size))

	if err := b.blobs.PutBlob(ctx, placed.Ref.Key, value, scope.RetentionDays); err != nil {
		span.RecordError(err)
		return domain.StoredValue{}, fmt.Errorf("store %d byte value: %w", placed.Ref.Size, err)
	}
	return placed, nil
}

// Get returns the bytes of a stored value: the inline bytes, or the referenced
// object once its size and SHA-256 match the reference. It returns a
// *BigValueUnavailableError or a *BigValueIntegrityError and never part of a
// value.
func (b *BigValues) Get(ctx context.Context, projectID string, value domain.StoredValue) ([]byte, error) {
	ref := value.Ref
	if ref == nil {
		return value.Inline, nil
	}
	if err := checkBigValueRef(projectID, *ref); err != nil {
		return nil, err
	}
	if b.blobs == nil {
		return nil, &BigValueUnavailableError{Key: ref.Key, Err: ErrBlobStoreNotConfigured}
	}

	ctx, span := otel.Tracer("strait").Start(ctx, "store.BigValueGet")
	defer span.End()
	span.SetAttributes(attribute.Int64("value.size", ref.Size))

	data, err := b.read(ctx, *ref)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}
	return data, nil
}

func (b *BigValues) read(ctx context.Context, ref domain.ValueRef) (data []byte, err error) {
	body, err := b.blobs.OpenBlob(ctx, ref.Key)
	if err != nil {
		return nil, &BigValueUnavailableError{Key: ref.Key, Err: err}
	}
	defer func() {
		if closeErr := body.Close(); closeErr != nil && err == nil {
			data, err = nil, &BigValueUnavailableError{Key: ref.Key, Err: closeErr}
		}
	}()

	// One byte past the expected size is enough to tell that an object is too
	// long, without loading whatever replaced it.
	data, err = io.ReadAll(io.LimitReader(body, ref.Size+1))
	if err != nil {
		return nil, &BigValueUnavailableError{Key: ref.Key, Err: err}
	}
	if int64(len(data)) != ref.Size {
		return nil, &BigValueIntegrityError{Key: ref.Key, Problem: BigValueSizeMismatch}
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != ref.SHA256 {
		return nil, &BigValueIntegrityError{Key: ref.Key, Problem: BigValueHashMismatch}
	}
	return data, nil
}

// checkBigValueRef refuses a reference before it reaches object storage. A key
// outside the project's prefix is reported as missing, so a caller cannot learn
// whether another project's object exists.
func checkBigValueRef(projectID string, ref domain.ValueRef) error {
	prefix, err := bigValueKeyPrefix(projectID)
	if err != nil {
		return err
	}
	name, owned := strings.CutPrefix(ref.Key, prefix)
	if !owned || !isCanonicalUUID(name) {
		return &BigValueUnavailableError{Key: ref.Key, Err: ErrBlobNotFound}
	}
	if ref.Size < 0 || ref.Size > domain.MaxValueSize {
		return &BigValueIntegrityError{Key: ref.Key, Problem: BigValueBadReference}
	}
	return nil
}

// bigValueKeyPrefix is the key prefix of a project's values. Only a canonical
// UUID is accepted, so no project id can reach into another's prefix.
func bigValueKeyPrefix(projectID string) (string, error) {
	if !isCanonicalUUID(projectID) {
		return "", errBigValueProjectID
	}
	return "values/" + projectID + "/", nil
}

func isCanonicalUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}
