package domain

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

// A published TypeID test vector, so the codec is checked against the spec and
// not only against itself.
const (
	vectorSuffix = "01h455vb4pex5vsknk084sn02q"
	vectorUUID   = "01890a5d-ac96-774b-bcce-b302099a8057"
)

func requireIDError(t *testing.T, err error, reason IDErrorReason) {
	t.Helper()
	var invalid *InvalidIDError
	require.ErrorAs(t, err, &invalid)
	require.Equal(t, reason, invalid.Reason)
}

func fixedClock(at time.Time) func() time.Time {
	return func() time.Time { return at }
}

func TestDOM001_EncodeAndDecode(t *testing.T) {
	t.Parallel()
	id := uuid.MustParse(vectorUUID)

	encoded, err := EncodeID(IDPrefixRun, id)
	require.NoError(t, err)
	assert.Equal(t, "run_"+vectorSuffix, encoded)

	prefix, decoded, err := DecodeID(encoded)
	require.NoError(t, err)
	assert.Equal(t, IDPrefixRun, prefix)
	assert.Equal(t, id, decoded)

	again, err := EncodeID(prefix, decoded)
	require.NoError(t, err)
	assert.Equal(t, encoded, again)
}

func TestDOM003_PrefixTable(t *testing.T) {
	t.Parallel()

	t.Run("DOM-003 every prefix is unique, well formed, and names one table", func(t *testing.T) {
		t.Parallel()
		prefixes := IDPrefixes()
		require.NotEmpty(t, prefixes)

		seenPrefix := map[IDPrefix]bool{}
		seenTable := map[string]bool{}
		for _, prefix := range prefixes {
			assert.False(t, seenPrefix[prefix], "prefix %q repeats", prefix)
			seenPrefix[prefix] = true
			assert.Regexp(t, `^[a-z]([a-z_]{0,61}[a-z])?$`, string(prefix))

			table := prefix.Table()
			assert.NotEmpty(t, table)
			assert.False(t, seenTable[table], "table %q repeats", table)
			seenTable[table] = true
		}
		assert.Equal(t, "runs", IDPrefixRun.Table())
		assert.Equal(t, "actions", IDPrefixAction.Table())
		assert.Equal(t, "event_subscriptions", IDPrefixEventTrigger.Table())
		assert.Equal(t, "workflow_run_waits", IDPrefixWorkflowWait.Table())
		assert.Empty(t, IDPrefix("nope").Table())
	})

	t.Run("DOM-003 a bad table fails at load", func(t *testing.T) {
		t.Parallel()
		bad := map[string][]idTablePrefix{
			"shared prefix":       {{table: "a", prefix: "x"}, {table: "b", prefix: "x"}},
			"repeated table":      {{table: "a", prefix: "x"}, {table: "a", prefix: "y"}},
			"missing table":       {{table: "", prefix: "x"}},
			"empty prefix":        {{table: "a", prefix: ""}},
			"upper case":          {{table: "a", prefix: "Run"}},
			"digit":               {{table: "a", prefix: "r2"}},
			"leading underscore":  {{table: "a", prefix: "_run"}},
			"trailing underscore": {{table: "a", prefix: "run_"}},
			"too long":            {{table: "a", prefix: IDPrefix(strings.Repeat("a", 64))}},
		}
		for name, entries := range bad {
			require.Error(t, checkIDPrefixTable(entries), name)
			assert.Panics(t, func() { mustIDPrefixTable(entries) }, name)
		}
		require.NoError(t, checkIDPrefixTable([]idTablePrefix{
			{table: "a", prefix: "a_b"},
			{table: "b", prefix: IDPrefix(strings.Repeat("a", 63))},
		}))
	})
}

func TestDOM004_ParseExpectedPrefix(t *testing.T) {
	t.Parallel()
	got, err := ParseID(IDPrefixRun, "run_"+vectorSuffix)
	require.NoError(t, err)
	assert.Equal(t, uuid.MustParse(vectorUUID), got)
}

func TestDOM005_WrongPrefix(t *testing.T) {
	t.Parallel()
	for _, expected := range IDPrefixes() {
		for _, given := range IDPrefixes() {
			if expected == given {
				continue
			}
			input := string(given) + "_" + vectorSuffix
			got, err := ParseID(expected, input)
			assert.Equal(t, uuid.Nil, got)
			var invalid *InvalidIDError
			require.ErrorAs(t, err, &invalid)
			assert.Equal(t, IDWrongPrefix, invalid.Reason)
			assert.Equal(t, expected, invalid.Expected)
			assert.Equal(t, ErrorKindNotFound, invalid.ErrorKind())
			assert.Contains(t, err.Error(), string(expected)+"_")
			assert.NotContains(t, err.Error(), vectorSuffix)
		}
	}
}

func TestDOM006_MissingPrefixOrSuffix(t *testing.T) {
	t.Parallel()
	for _, input := range []string{vectorSuffix, "_" + vectorSuffix, "", "run"} {
		_, err := ParseID(IDPrefixRun, input)
		requireIDError(t, err, IDMissingPrefix)
	}
	_, err := ParseID(IDPrefixRun, "run_")
	requireIDError(t, err, IDEmptySuffix)
}

func TestDOM007_SuffixLength(t *testing.T) {
	t.Parallel()
	for _, suffix := range []string{vectorSuffix[:25], vectorSuffix + "0"} {
		_, err := ParseID(IDPrefixRun, "run_"+suffix)
		requireIDError(t, err, IDBadLength)
	}
	_, err := ParseID(IDPrefixRun, "run_"+vectorSuffix)
	require.NoError(t, err)
}

func TestDOM008_BadCharacter(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"i", "l", "o", "u", "-", " ", "."} {
		_, err := ParseID(IDPrefixRun, "run_"+vectorSuffix[:25]+bad)
		requireIDError(t, err, IDBadCharacter)
	}
}

func TestDOM009_UpperCaseRejected(t *testing.T) {
	t.Parallel()
	for _, input := range []string{
		"RUN_" + strings.ToUpper(vectorSuffix),
		"run_" + strings.ToUpper(vectorSuffix),
		"Run_" + vectorSuffix,
	} {
		_, err := ParseID(IDPrefixRun, input)
		requireIDError(t, err, IDBadCharacter)
	}
}

func TestDOM010_Overflow(t *testing.T) {
	t.Parallel()
	highest := uuid.MustParse("ffffffff-ffff-7fff-bfff-ffffffffffff")
	encoded, err := EncodeID(IDPrefixRun, highest)
	require.NoError(t, err)
	require.Equal(t, byte('7'), encoded[len("run_")])

	got, err := ParseID(IDPrefixRun, encoded)
	require.NoError(t, err)
	assert.Equal(t, highest, got)

	for _, first := range "89abcdefghjkmnpqrstvwxyz" {
		_, err := ParseID(IDPrefixRun, "run_"+string(first)+vectorSuffix[1:])
		requireIDError(t, err, IDOverflow)
	}
}

func TestDOM012_NilUUID(t *testing.T) {
	t.Parallel()
	input := "run_" + strings.Repeat("0", 26)

	got, err := ParseID(IDPrefixRun, input)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, got)

	encoded, err := EncodeID(IDPrefixRun, uuid.Nil)
	require.NoError(t, err)
	assert.Equal(t, input, encoded)
	assert.NotEqual(t, uuid.Nil, NewID(), "the generator never makes the nil UUID")
}

func TestDOM013_OnlyVersion7(t *testing.T) {
	t.Parallel()
	for _, other := range []string{
		"6ba7b810-9dad-11d1-80b4-00c04fd430c8", // version 1
		"f47ac10b-58cc-4372-a567-0e02b2c3d479", // version 4
		"01890a5d-ac96-774b-3cce-b302099a8057", // version 7, wrong variant
	} {
		id := uuid.MustParse(other)
		_, err := EncodeID(IDPrefixRun, id)
		requireIDError(t, err, IDBadVersion)

		_, err = ParseID(IDPrefixRun, "run_"+rawIDSuffix(t, id))
		requireIDError(t, err, IDBadVersion)
	}
}

// The review of a webhook URL has no row, so its id is made from what it is about. No other kind has such an id.
func TestDOM013_TheReviewOfAURLHasADerivedID(t *testing.T) {
	t.Parallel()
	derived := uuid.MustParse("5c146b14-3c52-8afd-938a-375d0df1fbf6") // version 8
	encoded, err := EncodeID(IDPrefixWebhookURLReview, derived)
	require.NoError(t, err)
	got, err := ParseID(IDPrefixWebhookURLReview, encoded)
	require.NoError(t, err)
	assert.Equal(t, derived, got)
	_, err = EncodeID(IDPrefixWebhookSubscription, derived)
	requireIDError(t, err, IDBadVersion)
}

// rawIDSuffix encodes any UUID, including the ones EncodeID refuses.
func rawIDSuffix(t *testing.T, id uuid.UUID) string {
	t.Helper()
	var out strings.Builder
	var buffer, bits uint
	bits = 2 // 128 bits are padded to 130.
	for _, b := range id {
		buffer = buffer<<8 | uint(b)
		bits += 8
		for bits >= 5 {
			bits -= 5
			out.WriteByte(idAlphabet[buffer>>bits&0x1f])
		}
	}
	require.Len(t, out.String(), idSuffixLength)
	return out.String()
}

func TestDOM014_BurstInOneMillisecondIsMonotonic(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 4, 5, 6, 7, 8_000_000, time.UTC)
	generator := NewIDGenerator(fixedClock(at))

	previous := generator.New()
	previousText, err := EncodeID(IDPrefixRun, previous)
	require.NoError(t, err)
	for range 10_000 {
		next := generator.New()
		require.Positive(t, bytes.Compare(next[:], previous[:]))
		text, err := EncodeID(IDPrefixRun, next)
		require.NoError(t, err)
		require.Greater(t, text, previousText)
		require.Equal(t, at, IDTime(next))
		previous, previousText = next, text
	}
}

func TestDOM015_ConcurrentGeneration(t *testing.T) {
	t.Parallel()
	const goroutines, each = 50, 500

	var mu sync.Mutex
	seen := make(map[uuid.UUID]bool, goroutines*each)

	wg := tasks.New(t)
	for range goroutines {
		wg.Go(func() {
			made := make([]uuid.UUID, each)
			for i := range made {
				made[i] = NewID()
			}
			mu.Lock()
			defer mu.Unlock()
			for _, id := range made {
				seen[id] = true
			}
		})
	}
	wg.Wait()

	assert.Len(t, seen, goroutines*each)
}

func TestDOM016_ClockStepsBack(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	generator := NewIDGenerator(func() time.Time { return now })

	first := generator.New()
	now = now.Add(-time.Hour)
	second := generator.New()
	third := generator.New()

	assert.Positive(t, bytes.Compare(second[:], first[:]))
	assert.Positive(t, bytes.Compare(third[:], second[:]))
	assert.Equal(t, uuid.Version(7), second.Version())
	assert.Equal(t, uuid.RFC4122, second.Variant())
}

func TestDOM017_CreationTime(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 4, 5, 6, 7, 123_456_789, time.UTC)
	id := NewIDGenerator(fixedClock(at)).New()
	assert.Equal(t, at.Truncate(time.Millisecond), IDTime(id))

	assert.Equal(t, time.UnixMilli(0x01890a5dac96).UTC(), IDTime(uuid.MustParse(vectorUUID)))
}

func TestDOM018_RetentionCutoff(t *testing.T) {
	t.Parallel()
	cut := time.Date(2026, 3, 4, 5, 6, 7, 500_000_000, time.UTC)
	cutoff := RetentionCutoffID(cut)
	assert.Equal(t, cut, IDTime(cutoff))
	assert.Equal(t, uuid.Version(7), cutoff.Version())

	for _, offset := range []time.Duration{-24 * time.Hour, -time.Millisecond, -time.Nanosecond} {
		made := cut.Add(offset)
		generator := NewIDGenerator(fixedClock(made))
		for range 100 {
			id := generator.New()
			require.Negative(t, bytes.Compare(id[:], cutoff[:]), "made %s before the cutoff", -offset)
		}
	}
	for _, offset := range []time.Duration{0, time.Millisecond, 24 * time.Hour} {
		generator := NewIDGenerator(fixedClock(cut.Add(offset)))
		for range 100 {
			id := generator.New()
			require.GreaterOrEqual(t, bytes.Compare(id[:], cutoff[:]), 0, "made %s after the cutoff", offset)
		}
	}

	// A cutoff inside a millisecond keeps every row of that millisecond.
	assert.Equal(t, cutoff, RetentionCutoffID(cut.Add(900*time.Microsecond)))
	assert.Equal(t, time.UnixMilli(0).UTC(), IDTime(RetentionCutoffID(time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC))))
}

func TestDOM100_FirstFailingCheckWins(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		input string
		want  IDErrorReason
	}{
		{name: "wrong prefix and bad length", input: "act_abc", want: IDWrongPrefix},
		{name: "wrong prefix and bad character", input: "act_" + strings.Repeat("u", 26), want: IDWrongPrefix},
		{name: "bad length and bad character", input: "run_uuu", want: IDBadLength},
		{name: "bad character and overflow", input: "run_8" + strings.Repeat("u", 25), want: IDBadCharacter},
		{name: "bad prefix character and wrong prefix", input: "ACT_abc", want: IDBadCharacter},
		{name: "double prefix", input: "run_run_" + vectorSuffix, want: IDWrongPrefix},
	}
	for _, tc := range cases {
		for range 3 {
			_, err := ParseID(IDPrefixRun, tc.input)
			var invalid *InvalidIDError
			require.ErrorAs(t, err, &invalid, tc.name)
			assert.Equal(t, tc.want, invalid.Reason, tc.name)
		}
	}
}

func TestDOM001_UndeclaredPrefix(t *testing.T) {
	t.Parallel()
	_, err := EncodeID("nope", uuid.MustParse(vectorUUID))
	requireIDError(t, err, IDUnknownPrefix)
	_, err = ParseID("nope", "nope_"+vectorSuffix)
	requireIDError(t, err, IDUnknownPrefix)
	_, _, err = DecodeID("nope_" + vectorSuffix)
	requireIDError(t, err, IDUnknownPrefix)
}

func TestIDStringFormatAndOrder(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 4, 5, 6, 7, 8_000_000, time.UTC)
	generator := NewIDGenerator(fixedClock(at))

	previous := ""
	for range 200 {
		text := generator.NewString()
		require.Len(t, text, 36)
		require.Equal(t, byte('-'), text[8])
		require.Equal(t, byte('-'), text[13])
		require.Equal(t, byte('-'), text[18])
		require.Equal(t, byte('-'), text[23])
		parsed, err := uuid.Parse(text)
		require.NoError(t, err)
		require.Equal(t, uuid.Version(7), parsed.Version())
		require.Equal(t, uuid.RFC4122, parsed.Variant())
		require.Equal(t, at, IDTime(parsed))
		require.Greater(t, text, previous)
		previous = text
	}
}
