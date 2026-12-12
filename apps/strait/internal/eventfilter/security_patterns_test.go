package eventfilter

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// secFilterWithin fails the test when fn does not return within limit.
func secFilterWithin(t *testing.T, limit time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("evaluation did not finish within %s", limit)
	}
}

// TestSecurityFilterPatterns shows the subscription filter is a closed
// language of three comparisons: no pattern is compiled, so a hostile one
// cannot cost more than its own size.
func TestSecurityFilterPatterns(t *testing.T) {
	t.Parallel()

	t.Run("SEC-075 a pattern in a filter is compared as text and never compiled", func(t *testing.T) {
		t.Parallel()

		subject := strings.Repeat("a", 500_000) + "!"
		payload := json.RawMessage(fmt.Sprintf(`{"v":%q}`, subject))
		for _, pattern := range []string{`(a+)+$`, `(a|aa)+$`, `^(([a-z])+.)+[A-Z]([a-z])+$`, `[`, `(?P<x`, `\`} {
			expr := json.RawMessage(fmt.Sprintf(`{"eq":[["v",%q]]}`, pattern))
			secFilterWithin(t, 2*time.Second, func() {
				ok, err := Eval(expr, payload)
				if assert.NoError(t, err, "pattern %q", pattern) {
					assert.False(t, ok, "a pattern is only ever a literal to compare against")
				}
			})
		}
	})

	t.Run("SEC-075 an operator that would take a pattern or code is refused", func(t *testing.T) {
		t.Parallel()

		for _, expr := range []string{
			`{"regex":[["v","(a+)+$"]]}`,
			`{"match":[["v",".*"]]}`,
			`{"$where":"sleep(10)"}`,
			`{"expr":"1+1"}`,
			`{"eq":[["v","a"]],"script":"x"}`,
		} {
			_, err := Eval(json.RawMessage(expr), json.RawMessage(`{"v":"a"}`))
			assert.Error(t, err, expr)
		}
	})

	t.Run("SEC-075 filter size, path length, path depth, and condition count are capped", func(t *testing.T) {
		t.Parallel()

		payload := json.RawMessage(`{"a":1}`)

		conds := make([]string, maxFilterConditions+1)
		for i := range conds {
			conds[i] = `["a","1"]`
		}
		_, err := Eval(json.RawMessage(`{"eq":[`+strings.Join(conds, ",")+`]}`), payload)
		require.Error(t, err, "too many conditions")

		_, err = Eval(json.RawMessage(fmt.Sprintf(`{"has":[%q]}`, strings.Repeat("a", maxFilterPathLength+1))), payload)
		require.Error(t, err, "path over the length cap")

		_, err = Eval(json.RawMessage(fmt.Sprintf(`{"has":[%q]}`, strings.TrimSuffix(strings.Repeat("a.", maxFilterPathDepth+1), "."))), payload)
		require.Error(t, err, "path over the depth cap")

		huge := `{"has":["a"],"eq":[["a","` + strings.Repeat("x", maxFilterBytes) + `"]]}`
		_, err = Eval(json.RawMessage(huge), payload)
		require.Error(t, err, "filter over the byte cap")

		_, err = Eval(json.RawMessage(`{"has":["a"]}`), json.RawMessage(`{"a":"`+strings.Repeat("x", maxPayloadBytes)+`"}`))
		assert.Error(t, err, "payload over the byte cap")
	})

	t.Run("SEC-075 the largest allowed filter over the largest allowed payload ends in bounded time", func(t *testing.T) {
		t.Parallel()

		path := strings.TrimSuffix(strings.Repeat("a.", maxFilterPathDepth), ".")
		conds := make([]string, maxFilterConditions)
		for i := range conds {
			conds[i] = fmt.Sprintf(`[%q,"x"]`, path)
		}
		expr := json.RawMessage(`{"ne":[` + strings.Join(conds, ",") + `]}`)

		nested := strings.Repeat(`{"a":`, maxFilterPathDepth) + `"y"` + strings.Repeat(`}`, maxFilterPathDepth)
		payload := json.RawMessage(`{"pad":"` + strings.Repeat("p", maxPayloadBytes-len(nested)-64) + `","a":` + nested[5:len(nested)-1] + `}`)
		require.LessOrEqual(t, len(payload), maxPayloadBytes)

		secFilterWithin(t, 5*time.Second, func() {
			_, err := Eval(expr, payload)
			assert.NoError(t, err)
		})
	})

	t.Run("SEC-075 a payload nested far past the path depth is read to the decoder limit and no further", func(t *testing.T) {
		t.Parallel()

		const depth = 100_000
		payload := json.RawMessage(strings.Repeat(`{"a":`, depth) + `1` + strings.Repeat(`}`, depth))
		secFilterWithin(t, 5*time.Second, func() {
			_, err := Eval(json.RawMessage(`{"has":["a.a.a"]}`), payload)
			assert.Error(t, err, "the JSON decoder refuses nesting past its depth limit")
		})
	})
}
