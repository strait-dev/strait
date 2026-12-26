package pipelines

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
)

// PIPE-282: only a payload that repeats a key changes, and its numbers keep their digits.
func TestOneValuePerKey_PIPE282(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct{ payload, want string }{
		"PIPE-282 the last value wins":        {`{"id":"a","id":"b"}`, `{"id":"b"}`},
		"PIPE-282 in an object of a list":     {`{"items":[{"n":1,"n":{"a":1,"a":2}}]}`, `{"items":[{"n":{"a":2}}]}`},
		"PIPE-282 a large number is kept":     {`{"n":1,"n":12345678901234567890.10}`, `{"n":12345678901234567890.10}`},
		"PIPE-282 no repeat, nothing changes": {`{ "b": 1.50, "a": "<x>" }`, `{ "b": 1.50, "a": "<x>" }`},
		"PIPE-282 no payload":                 {``, ``},
		"PIPE-282 not JSON":                   {`{"id":`, `{"id":`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, string(oneValuePerKey(json.RawMessage(test.payload))))
		})
	}
}
