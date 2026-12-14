package bigvalue

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"sync/atomic"

	"strait/internal/domain"
	"strait/internal/store"
)

// checkedReader passes a value through and ends with io.EOF only when its size
// and hash match the reference. It holds back the read that completes the value
// until then, so whoever reads it never gets all bytes of a wrong value. An upload
// with a declared length therefore stays incomplete, and storage refuses it.
type checkedReader struct {
	src     io.Reader
	key     string
	want    []byte
	left    int64
	hash    hash.Hash
	readErr func(error) error
	// result is how the stream ended. An HTTP client may still read the body
	// after its call has returned, so the two sides share only this.
	result atomic.Pointer[error]
}

func newCheckedReader(src io.Reader, ref domain.ValueRef, readErr func(error) error) (*checkedReader, error) {
	want, ok := parseSHA256(ref.SHA256)
	if !ok || ref.Size < 1 {
		return nil, &store.BigValueIntegrityError{Key: ref.Key, Problem: store.BigValueBadReference}
	}
	return &checkedReader{src: src, key: ref.Key, want: want, left: ref.Size, hash: sha256.New(), readErr: readErr}, nil
}

// Read implements io.Reader.
func (r *checkedReader) Read(p []byte) (int, error) {
	if err := r.end(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if int64(len(p)) > r.left {
		p = p[:r.left]
	}
	n, err := r.src.Read(p)
	r.left -= int64(n)
	_, _ = r.hash.Write(p[:n]) // A hash never returns an error.
	if r.left > 0 {
		switch {
		case err == nil:
			return n, nil
		case errors.Is(err, io.EOF):
			return 0, r.wrong(store.BigValueSizeMismatch)
		default:
			return 0, r.stop(r.readErr(err))
		}
	}

	if err == nil {
		var extra [1]byte
		_, err = io.ReadFull(r.src, extra[:])
		if err == nil {
			return 0, r.wrong(store.BigValueSizeMismatch)
		}
	}
	if !errors.Is(err, io.EOF) {
		return 0, r.stop(r.readErr(err))
	}
	if !bytes.Equal(r.hash.Sum(nil), r.want) {
		return 0, r.wrong(store.BigValueHashMismatch)
	}
	whole := io.EOF
	r.result.Store(&whole) // The next Read returns it.
	return n, nil
}

// end returns io.EOF after a whole, correct value, nil while it is not read to
// its end, and otherwise the error that stopped it.
func (r *checkedReader) end() error {
	if err := r.result.Load(); err != nil {
		return *err
	}
	return nil
}

func (r *checkedReader) stop(err error) error {
	r.result.Store(&err)
	return err
}

func (r *checkedReader) wrong(problem store.BigValueProblem) error {
	return r.stop(&store.BigValueIntegrityError{Key: r.key, Problem: problem})
}

// parseSHA256 reads the one spelling of a hash a reference may have.
func parseSHA256(s string) ([]byte, bool) {
	sum, err := hex.DecodeString(s)
	if err != nil || len(sum) != sha256.Size || hex.EncodeToString(sum) != s {
		return nil, false
	}
	return sum, true
}
