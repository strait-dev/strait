package bigvalue

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestCheckedReader(t *testing.T) {
	t.Parallel()
	const value = "the bytes of one value"
	sum := sha256.Sum256([]byte(value))
	ref := domain.ValueRef{Key: "k", Size: int64(len(value)), SHA256: hex.EncodeToString(sum[:])}
	broken := errors.New("connection reset")

	// Every way a source may split its reads and report its end.
	sources := map[string]func(string) io.Reader{
		"whole":         func(s string) io.Reader { return strings.NewReader(s) },
		"byte by byte":  func(s string) io.Reader { return iotest.OneByteReader(strings.NewReader(s)) },
		"end with data": func(s string) io.Reader { return iotest.DataErrReader(strings.NewReader(s)) },
	}
	for name, source := range sources {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			read := func(src io.Reader) (string, error) {
				r, err := newCheckedReader(src, ref, func(err error) error { return err })
				require.NoError(t, err)
				got, err := io.ReadAll(r)
				if err == nil {
					assert.Equal(t, io.EOF, r.end())
				} else {
					assert.Equal(t, err, r.end(), "the end is remembered for the side that did not read")
				}
				return string(got), err
			}

			got, err := read(source(value))
			require.NoError(t, err)
			assert.Equal(t, value, got)

			for problem, bytes := range map[store.BigValueProblem][]string{
				store.BigValueSizeMismatch: {value[:len(value)-1], value + "!", ""},
				store.BigValueHashMismatch: {"The" + value[3:], value[:len(value)-1] + "!"},
			} {
				for _, wrong := range bytes {
					got, err := read(source(wrong))
					var integrity *store.BigValueIntegrityError
					require.ErrorAs(t, err, &integrity, wrong)
					assert.Equal(t, problem, integrity.Problem, wrong)
					assert.Less(t, len(got), len(value), "WFL-052: all bytes of a wrong value came through")
				}
			}

			got, err = read(io.MultiReader(source(value[:5]), iotest.ErrReader(broken)))
			require.ErrorIs(t, err, broken)
			assert.Less(t, len(got), len(value))
			got, err = read(io.MultiReader(source(value), iotest.ErrReader(broken)))
			require.ErrorIs(t, err, broken, "an error after the last byte is not an end")
			assert.Less(t, len(got), len(value))
		})
	}
}

func TestNewRefusesAGraceThatAnUploadCanOutlive(t *testing.T) {
	t.Parallel()
	db := struct{ DB }{}
	for name, opts := range map[string]Options{
		"as long as the upload":       {Grace: time.Hour, UploadTimeout: time.Hour},
		"less than a signed request":  {Grace: 20 * time.Minute, UploadTimeout: 6 * time.Minute},
		"negative grace":              {Grace: -time.Hour},
		"negative timeout":            {UploadTimeout: -time.Second},
		"default grace, long timeout": {UploadTimeout: DefaultGrace},
	} {
		_, err := New(db, nil, opts)
		require.Error(t, err, name)
	}
	_, err := New(nil, nil, Options{})
	require.ErrorIs(t, err, errNoDatabase)

	values, err := New(db, nil, Options{})
	require.NoError(t, err)
	assert.Equal(t, DefaultGrace, values.opts.Grace)
	assert.Equal(t, DefaultUploadTimeout, values.opts.UploadTimeout)
}
