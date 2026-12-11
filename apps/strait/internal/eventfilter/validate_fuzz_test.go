package eventfilter

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
)

// FuzzTOOL109ValidateAgreesWithEval: a filter that is accepted where it is
// written down is one that can be evaluated, and the other way round.
func FuzzTOOL109ValidateAgreesWithEval(f *testing.F) {
	for _, seed := range []string{
		``, `null`, `{}`, `{"eq":[["type","order.created"]]}`, `{"has":[""]}`, `{"ne":[["a.b","1"]]}`,
		`{"eq":[["a"]]}`, `{"eq":[["a","b","c"]]}`, `{"unknown":1}`, `[]`, `"x"`, `{"eq":null}`, `{} trailing`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, filter []byte) {
		written := Validate(json.RawMessage(filter))
		_, evaluated := Eval(json.RawMessage(filter), json.RawMessage(`{"type":"order.created","a":{"b":1}}`))
		assert.Equal(t, written == nil, evaluated == nil, "Validate: %v, Eval: %v", written, evaluated)
	})
}
