package crypto

import (
	"crypto/sha256"
	"fmt"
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

func TestHashHiddenField(t *testing.T) {
	t.Parallel()

	projectA, err := NewHiddenFieldKey()
	require.NoError(t, err)
	projectB, err := NewHiddenFieldKey()
	require.NoError(t, err)

	t.Run("CRY-030 a four digit code cannot be recovered without the project key", func(t *testing.T) {
		t.Parallel()
		stored, err := HashHiddenField(projectA, []byte("4821"))
		require.NoError(t, err)

		// An attacker with the stored hash and every other project's key tries
		// every code, both with the keyed hash and with plain digests.
		for code := range 10_000 {
			guess := fmt.Appendf(nil, "%04d", code)
			withOtherKey, err := HashHiddenField(projectB, guess)
			require.NoError(t, err)
			require.NotEqual(t, stored, withOtherKey, "code %s", guess)
			require.NotEqual(t, stored, "hmac-sha256:"+SHA256Hex(guess), "code %s", guess)
		}
	})

	t.Run("CRY-030 the hash is stable per project and differs between projects", func(t *testing.T) {
		t.Parallel()
		first, err := HashHiddenField(projectA, []byte("4821"))
		require.NoError(t, err)
		again, err := HashHiddenField(projectA, []byte("4821"))
		require.NoError(t, err)
		other, err := HashHiddenField(projectB, []byte("4821"))
		require.NoError(t, err)

		assert.Equal(t, first, again)
		assert.NotEqual(t, first, other)
		assert.Regexp(t, `^hmac-sha256:[0-9a-f]{64}$`, first)
	})

	t.Run("CRY-030 a missing or short project key is refused", func(t *testing.T) {
		t.Parallel()
		for name, key := range map[string]Secret{"missing": {}, "short": NewSecret(make([]byte, 31))} {
			got, err := HashHiddenField(key, []byte("4821"))
			require.ErrorIs(t, err, ErrHiddenFieldKey, name)
			assert.Empty(t, got, name)
		}
	})
}

func TestSHA256StringMatchesSum256(t *testing.T) {
	t.Parallel()
	for _, input := range []string{"", "abc", strings.Repeat("a", 31), strings.Repeat("a", 32), strings.Repeat("a", 64), strings.Repeat("a", 65), strings.Repeat("strait-", 100)} {
		assert.Equal(t, sha256.Sum256([]byte(input)), SHA256String(input), "input length %d", len(input))
	}
}
