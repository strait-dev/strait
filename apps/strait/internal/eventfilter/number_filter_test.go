package eventfilter

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFilterComparesNumbersByValue(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		payload, value string
		want           bool
	}{
		"the number itself above 2^53":         {`9007199254740993`, `9007199254740993`, true},
		"its neighbor above 2^53":              {`9007199254740993`, `9007199254740992`, false},
		"an integer that is not in short form": {`1234567`, `1234567`, true},
		"the form a stored filter had to use":  {`1234567`, `1.234567e+06`, true},
		"a fraction of zero":                   {`1.0`, `1`, true},
		"more digits than a float has":         {`0.12345678901234567890`, `0.1234567890123456789`, true},
		"a number past every float":            {`1e999`, `1E+999`, true},
		"a string that spells the number":      {`"1234567"`, `1234567`, true},
		"a string is compared as text":         {`"1.0"`, `1`, false},
		"text that is no number":               {`1`, `one`, false},
		"a list reads as before":               {`[1.0,2]`, `[1 2]`, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			payload := json.RawMessage(`{"n":` + tc.payload + `}`)
			eq, err := Eval(json.RawMessage(`{"eq":[["n","`+tc.value+`"]]}`), payload)
			require.NoError(t, err)
			assert.Equal(t, tc.want, eq, "eq")
			ne, err := Eval(json.RawMessage(`{"ne":[["n","`+tc.value+`"]]}`), payload)
			require.NoError(t, err)
			assert.Equal(t, !tc.want, ne, "ne")
		})
	}
}

// A condition on an object does not change what a later condition reads inside it.
func TestFilterReadsANumberInsideAnObjectItHasRead(t *testing.T) {
	t.Parallel()
	ok, err := Eval(json.RawMessage(`{"ne":[["o","x"],["o.n","9007199254740992"]],"has":["o.n"]}`),
		json.RawMessage(`{"o":{"n":9007199254740993}}`))
	require.NoError(t, err)
	assert.True(t, ok)
}

// A payload with anything after its object is refused, as it was before numbers kept their text.
func TestFilterRefusesTrailingData(t *testing.T) {
	t.Parallel()
	for _, payload := range []string{`{"n":1} {"n":2}`, `{"n":1}]`, `{"n":1} x`, `{"n":01}`, ``} {
		_, err := Eval(json.RawMessage(`{"has":["n"]}`), json.RawMessage(payload))
		require.ErrorContains(t, err, "invalid payload", payload)
	}
	ok, err := Eval(json.RawMessage(`{"has":["n"]}`), json.RawMessage("{\"n\":1}\n "))
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestFilterWithHugeNumbersIsCheap(t *testing.T) {
	t.Parallel()
	conditions := strings.TrimSuffix(strings.Repeat(`["n","1e999999998"],`, maxFilterConditions), ",")
	start := time.Now()
	ok, err := Eval(json.RawMessage(`{"ne":[`+conditions+`]}`), json.RawMessage(`{"n":1e999999999}`))
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Less(t, time.Since(start), time.Second)
}
