package domain

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseDeclaredError(t *testing.T) {
	t.Parallel()

	t.Run("an error that says nothing about retries is retried", func(t *testing.T) {
		t.Parallel()
		declared, err := ParseDeclaredError([]byte(`{"type":"rate_limited"}`))
		require.NoError(t, err)
		assert.True(t, declared.Retries())
		assert.Zero(t, declared.RetryAfter())
		assert.Equal(t, "rate_limited", declared.Error())
	})

	t.Run("every field is read", func(t *testing.T) {
		t.Parallel()
		declared, err := ParseDeclaredError([]byte(
			`{"type":"card.declined","message":"no funds","retry":false,"retry_after_ms":1500,"data":{"code":51}}`))
		require.NoError(t, err)
		assert.False(t, declared.Retries())
		assert.Equal(t, 1500*time.Millisecond, declared.RetryAfter())
		assert.Equal(t, "card.declined: no funds", declared.Error())
		assert.JSONEq(t, `{"code":51}`, string(declared.Data))
	})

	t.Run("a huge delay does not overflow", func(t *testing.T) {
		t.Parallel()
		declared, err := ParseDeclaredError([]byte(`{"type":"later","retry_after_ms":9223372036854775807}`))
		require.NoError(t, err)
		assert.Equal(t, MaxRetryDelaySecs*time.Second, declared.RetryAfter())
	})

	for name, raw := range map[string]string{
		"not JSON":            `card declined`,
		"no type":             `{"message":"no funds"}`,
		"type with a space":   `{"type":"card declined"}`,
		"type too long":       `{"type":"` + strings.Repeat("a", 129) + `"}`,
		"negative delay":      `{"type":"later","retry_after_ms":-1}`,
		"NUL in the message":  `{"type":"later","message":"a\u0000b"}`,
		"NUL in the data":     `{"type":"later","data":{"a":["a\u0000b"]}}`,
		"NUL in a key":        `{"type":"later","data":{"a\u0000b":1}}`,
		"number without end":  `{"type":"later","data":1e999}`,
		"data nested too far": `{"type":"later","data":` + strings.Repeat("[", 200) + strings.Repeat("]", 200) + `}`,
		"larger than allowed": `{"type":"later","message":"` + strings.Repeat("a", MaxDeclaredErrorBytes) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseDeclaredError([]byte(raw))
			require.ErrorIs(t, err, ErrInvalidDeclaredError)
		})
	}
}

func TestDeclaredErrorDataIsStorable(t *testing.T) {
	t.Parallel()
	declared, err := ParseDeclaredError([]byte(`{"type":"later","data":{"id":9007199254740993,"half":"\ud800"}}`))
	require.NoError(t, err)
	assert.JSONEq(t, `{"id":9007199254740993,"half":"\ufffd"}`, string(declared.Data))
	assert.Contains(t, string(declared.Data), "9007199254740993", "a large id keeps its digits")
}

// A worker's error arrives in fields and is stored as JSON, so what NewDeclaredError accepts has to be
// readable again.
func TestDeclaredErrorRoundTrip(t *testing.T) {
	t.Parallel()
	sent, err := NewDeclaredError(DeclaredError{
		Type: "later", Message: `say "no"`, Retry: new(false), RetryAfterMs: 5, Data: json.RawMessage(`[1]`),
	})
	require.NoError(t, err)
	encoded, err := json.Marshal(sent)
	require.NoError(t, err)
	read, err := ParseDeclaredError(encoded)
	require.NoError(t, err)
	assert.Equal(t, sent, read)
}
