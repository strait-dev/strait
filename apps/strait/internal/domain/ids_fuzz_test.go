package domain

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// asUUIDv7 forces the version and variant bits onto any 128 bits.
func asUUIDv7(hi, lo uint64) uuid.UUID {
	var id uuid.UUID
	for i := range 8 {
		id[i] = byte(hi >> (56 - 8*i))
		id[8+i] = byte(lo >> (56 - 8*i))
	}
	id[6] = id[6]&0x0f | 0x70
	id[8] = id[8]&0x3f | 0x80
	return id
}

func TestDOM002_RandomIDsRoundTrip(t *testing.T) {
	t.Parallel()
	prefixes := IDPrefixes()
	source := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // reproducible test input

	for i := range 10_000 {
		prefix := prefixes[i%len(prefixes)]
		id := asUUIDv7(source.Uint64(), source.Uint64())

		encoded, err := EncodeID(prefix, id)
		require.NoError(t, err)
		require.Len(t, encoded, len(prefix)+1+26)

		gotPrefix, gotID, err := DecodeID(encoded)
		require.NoError(t, err)
		require.Equal(t, prefix, gotPrefix)
		require.Equal(t, id, gotID)
	}
}

func FuzzDOM002IDRoundTrip(f *testing.F) {
	f.Add(uint64(0), uint64(0), uint(0))
	f.Add(^uint64(0), ^uint64(0), uint(22))
	f.Add(uint64(0x01890a5dac96774b), uint64(0xbcceb302099a8057), uint(7))

	f.Fuzz(func(t *testing.T, hi, lo uint64, pick uint) {
		prefixes := IDPrefixes()
		prefix := prefixes[pick%uint(len(prefixes))]
		id := asUUIDv7(hi, lo)

		encoded, err := EncodeID(prefix, id)
		require.NoError(t, err)
		got, err := ParseID(prefix, encoded)
		require.NoError(t, err)
		require.Equal(t, id, got)
	})
}

func FuzzDOM011HostileIDs(f *testing.F) {
	for _, seed := range []string{
		"", " ", "\x00", "run_\x00", "run_run_01h455vb4pex5vsknk084sn02q", "run_ünïcödé",
		strings.Repeat("a", 10_240), "run_" + strings.Repeat("0", 10_240), strings.Repeat("_", 10_240),
		"run_01h455vb4pex5vsknk084sn02q",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, input string) {
		id, err := ParseID(IDPrefixRun, input)
		if err != nil {
			var invalid *InvalidIDError
			require.ErrorAs(t, err, &invalid)
			assert.Equal(t, uuid.Nil, id)
			assert.Less(t, len(err.Error()), 100, "the message must not echo the input")
		} else {
			// Anything accepted is the one spelling of that id.
			encoded, err := EncodeID(IDPrefixRun, id)
			require.NoError(t, err)
			require.Equal(t, input, encoded)
		}

		if _, _, err := DecodeID(input); err != nil {
			var invalid *InvalidIDError
			require.ErrorAs(t, err, &invalid)
		}
	})
}
