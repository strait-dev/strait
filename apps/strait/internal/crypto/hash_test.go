package crypto

import (
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSHA256Hex(t *testing.T) {
	t.Parallel()

	// Vectors from FIPS 180-4 and `sha256sum`.
	const (
		emptySum = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
		abcSum   = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
		// 1,000,000 repetitions of 'a'.
		millionASum = "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
	)

	t.Run("CRY-029 known vectors for empty, abc and one million bytes", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, emptySum, SHA256Hex(nil))
		assert.Equal(t, emptySum, SHA256Hex([]byte{}))
		assert.Equal(t, abcSum, SHA256Hex([]byte("abc")))
		assert.Equal(t, millionASum, SHA256Hex([]byte(strings.Repeat("a", 1_000_000))))
	})

	t.Run("CRY-029 a stream gives the one-shot result however it is split", func(t *testing.T) {
		t.Parallel()
		data := []byte(strings.Repeat("strait-record-chain-", 5_000))
		want := SHA256Hex(data)

		got, err := SHA256HexReader(strings.NewReader(string(data)))
		require.NoError(t, err)
		assert.Equal(t, want, got)

		// Seven uneven pieces, one byte at a time, and a half-reading reader.
		pieces := io.MultiReader(
			strings.NewReader(string(data[:1])), strings.NewReader(string(data[1:100])),
			strings.NewReader(string(data[100:1000])), strings.NewReader(string(data[1000:4096])),
			strings.NewReader(string(data[4096:4097])), strings.NewReader(string(data[4097:50000])),
			strings.NewReader(string(data[50000:])),
		)
		got, err = SHA256HexReader(pieces)
		require.NoError(t, err)
		assert.Equal(t, want, got)

		got, err = SHA256HexReader(iotest.OneByteReader(strings.NewReader(string(data[:2000]))))
		require.NoError(t, err)
		assert.Equal(t, SHA256Hex(data[:2000]), got)

		got, err = SHA256HexReader(strings.NewReader(""))
		require.NoError(t, err)
		assert.Equal(t, emptySum, got)
	})

	t.Run("CRY-029 a read error is returned and no digest is", func(t *testing.T) {
		t.Parallel()
		got, err := SHA256HexReader(iotest.ErrReader(io.ErrUnexpectedEOF))
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Empty(t, got)
	})
}
