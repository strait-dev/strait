package pipelines

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// secCondWithin runs fn and fails the test when it does not return within
// limit, which is how a runaway evaluator would show.
func secCondWithin(t *testing.T, limit time.Duration, fn func()) {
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

// TestSecurityConditionLanguage proves a pipeline condition is data, never
// code: it names a fixed set of operators, and an operand is only compared.
//
//nolint:paralleltest // Its time limits need the processor to themselves.
func TestSecurityConditionLanguage(t *testing.T) {
	statuses := map[string]domain.StepRunStatus{"build": domain.StepCompleted}

	t.Run("SEC-072 an operator outside the closed set is refused", func(t *testing.T) {
		for _, op := range []string{
			"exec", "eval", "shell", "system", "require", "import", "script", "expr",
			"__proto__", "constructor", "${7*7}", "{{7*7}}", "eq;exec", "EQ", " eq", "eq\x00",
		} {
			cond := json.RawMessage(fmt.Sprintf(`{"type":%q,"left":"a","right":"a"}`, op))
			ok, err := EvaluateCondition(cond, statuses)
			require.Error(t, err, "operator %q must be refused", op)
			assert.False(t, ok, "operator %q must not run the step", op)
		}
	})

	t.Run("SEC-072 an operand that looks like code is compared as text", func(t *testing.T) {
		for _, operand := range []string{
			"${7*7}", "{{7*7}}", "$(id)", "`id`", "'; DROP TABLE job_runs; --",
			"os.Exit(1)", "process.exit(1)", "__import__('os').system('id')", "<script>alert(1)</script>",
		} {
			encoded, err := json.Marshal(operand)
			require.NoError(t, err)

			eq := json.RawMessage(fmt.Sprintf(`{"type":"eq","left":%s,"right":%s}`, encoded, encoded))
			ok, err := EvaluateCondition(eq, statuses)
			require.NoError(t, err)
			assert.True(t, ok, "%q equals itself and nothing else runs", operand)

			ne := json.RawMessage(fmt.Sprintf(`{"type":"eq","left":%s,"right":"49"}`, encoded))
			ok, err = EvaluateCondition(ne, statuses)
			require.NoError(t, err)
			assert.False(t, ok, "%q must not be evaluated into a value", operand)
		}
	})

	t.Run("SEC-075 a regex runs in linear time and within its length limits", func(t *testing.T) {
		subject := strings.Repeat("a", maxRegexInputLen-1) + "!"
		for _, pattern := range []string{`(a+)+$`, `(a|aa)+$`, `(a*)*b`, `^(([a-z])+.)+[A-Z]([a-z])+$`, `(.*a){20}`} {
			secCondWithin(t, 5*time.Second, func() {
				cond := json.RawMessage(fmt.Sprintf(`{"type":"regex","left":%q,"right":%q}`, subject, pattern))
				_, err := EvaluateCondition(cond, statuses)
				assert.NoError(t, err, "pattern %s", pattern)
			})
		}

		long := strings.Repeat("a", maxRegexPatternLen+1)
		_, err := EvaluateCondition(json.RawMessage(fmt.Sprintf(`{"type":"regex","left":"a","right":%q}`, long)), statuses)
		require.Error(t, err, "a pattern over the length limit is refused")

		_, err = EvaluateCondition(json.RawMessage(fmt.Sprintf(`{"type":"regex","left":%q,"right":"a"}`, strings.Repeat("a", maxRegexInputLen+1))), statuses)
		assert.Error(t, err, "an input over the length limit is refused")
	})

	t.Run("SEC-072 a deeply nested condition is refused before it is evaluated", func(t *testing.T) {
		const depth = 20000
		for _, wrap := range []string{"not", "all_of", "any_of"} {
			open, closing := `{"type":"not","condition":`, `}`
			if wrap != "not" {
				open, closing = `{"type":"`+wrap+`","conditions":[`, `]}`
			}
			cond := json.RawMessage(strings.Repeat(open, depth) + `{"type":"step_status","step_ref":"build","status":"completed"}` + strings.Repeat(closing, depth))
			secCondWithin(t, 2*time.Second, func() {
				ok, err := EvaluateCondition(cond, statuses)
				if assert.Error(t, err, "%s nested %d deep", wrap, depth) {
					assert.False(t, ok)
				}
			})
		}
	})

	t.Run("SEC-072 nesting inside a string does not count toward the depth limit", func(t *testing.T) {
		brackets := strings.Repeat("[", maxConditionJSONDepth*4)
		cond := json.RawMessage(fmt.Sprintf(`{"type":"eq","left":%q,"right":%q}`, brackets, brackets))
		ok, err := EvaluateCondition(cond, statuses)
		require.NoError(t, err)
		assert.True(t, ok)
	})

	t.Run("SEC-072 a condition within the depth limit still evaluates", func(t *testing.T) {
		const depth = 30
		cond := json.RawMessage(strings.Repeat(`{"type":"not","condition":`, depth) +
			`{"type":"step_status","step_ref":"build","status":"completed"}` + strings.Repeat(`}`, depth))
		ok, err := EvaluateCondition(cond, statuses)
		require.NoError(t, err)
		assert.True(t, ok, "an even number of negations keeps the result")
	})

	t.Run("SEC-072 a wide condition ends in bounded time", func(t *testing.T) {
		parts := make([]string, 50000)
		for i := range parts {
			parts[i] = `{"type":"step_status","step_ref":"build","status":"completed"}`
		}
		cond := json.RawMessage(`{"type":"all_of","conditions":[` + strings.Join(parts, ",") + `]}`)
		secCondWithin(t, 20*time.Second, func() {
			ok, err := EvaluateCondition(cond, statuses)
			if assert.NoError(t, err) {
				assert.True(t, ok)
			}
		})
	})
}
