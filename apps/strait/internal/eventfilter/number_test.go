package eventfilter

import (
	"encoding/json"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCompareNumbers(t *testing.T) {
	t.Parallel()
	nines := strings.Repeat("9", 40)
	for _, tc := range []struct {
		a, b string
		want int
	}{
		{"9007199254740992", "9007199254740993", -1},
		{"-9007199254740992", "-9007199254740993", 1},
		{"9007199254740993", "9007199254740993.0", 0},
		{"1", "1.0", 0},
		{"1.50", "1.5", 0},
		{"100", "1e2", 0},
		{"1.234567e+06", "1234567", 0},
		{"0.00012", "1.2E-4", 0},
		{"0", "-0.0", 0},
		{"0e5", "0", 0},
		{"0", "0.001", -1},
		{"0", "-1e-999999999", 1},
		{"-1", "1", -1},
		{"99", "100", -1},
		{"0.1", "0.09", 1},
		{"1e-2", "0.02", -1},
		{"1e999999999", "1e999999998", 1},
		{"1e999999999", "10e999999998", 0},
		{"-1e999999999", "1", -1},
		{"1e-999999999", "1", -1},
		{"1e" + nines, "1e-" + nines, 1},
		{"1e1" + strings.Repeat("0", 40), "10e" + nines, 0},
		{"1e1" + strings.Repeat("0", 40), "11e" + nines, -1},
		{"1e-1" + strings.Repeat("0", 40), "0.1e-" + nines, 0},
		{"1e0005", "100000", 0},
	} {
		got, ok := compareNumbers(tc.a, tc.b)
		require.True(t, ok, "%s and %s", tc.a, tc.b)
		assert.Equal(t, tc.want, got, "%s and %s", tc.a, tc.b)
		got, _ = compareNumbers(tc.b, tc.a)
		assert.Equal(t, -tc.want, got, "%s and %s", tc.b, tc.a)
	}
	for _, text := range []string{"", "-", "+1", " 1", "1 ", "01", "1.", ".5", "1e", "1e+", "0x10", "1_000", "NaN", "Infinity", "1.2.3"} {
		_, ok := compareNumbers(text, "1")
		assert.False(t, ok, "%q is not a JSON number", text)
	}
}

// A number is ten bytes of text and may have a billion digits: the compare costs what the text costs.
//
//nolint:paralleltest // AllocsPerRun refuses to run beside other tests.
func TestCompareNumbersCostsWhatTheTextCosts(t *testing.T) {
	// A cost that grows with the square of the text is over a minute for one pair on a fast machine. A cost that
	// grows with the text took 7 s for all of them on a busy one under the race detector.
	const size = 1 << 18
	digits, zeros := strings.Repeat("7", size), strings.Repeat("0", size)
	start := time.Now()
	for _, pair := range [][2]string{
		{"1e999999999", "1e-999999999"},
		{"1e" + digits, "1e" + digits},
		{"1" + zeros, "1e262144"},
		{"0." + zeros + "1", "1e-262145"},
		{digits, digits + ".0"},
	} {
		assert.Zero(t, testing.AllocsPerRun(1, func() { compareNumbers(pair[0], pair[1]) }), "it allocates nothing")
	}
	assert.Less(t, time.Since(start), 30*time.Second)
}

func FuzzCompareNumbers(f *testing.F) {
	f.Add("9007199254740993", "9007199254740992.0")
	f.Add("-0.0012e3", "-1.2")
	f.Add("0e7", "00")
	f.Fuzz(func(t *testing.T, a, b string) {
		isNumber := func(text string) bool {
			return text != "" && json.Valid([]byte(text)) && strings.ContainsAny(text[:1], "-0123456789") && strings.TrimSpace(text) == text
		}
		got, ok := compareNumbers(a, b)
		require.Equal(t, isNumber(a) && isNumber(b), ok)
		if !ok || len(a) > 20 || len(b) > 20 {
			return
		}
		left, right := new(big.Rat), new(big.Rat)
		for text, into := range map[string]*big.Rat{a: left, b: right} {
			if exp := strings.IndexAny(text, "eE"); exp >= 0 && len(text)-exp > 5 {
				return
			}
			if _, ok := into.SetString(text); !ok {
				return
			}
		}
		if a == b {
			right = left
		}
		assert.Equal(t, left.Cmp(right), got)
	})
}
