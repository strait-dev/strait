package pipelines

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConditionComparesNumbersByValue(t *testing.T) {
	t.Parallel()
	start := time.Now()
	for cond, want := range map[string]bool{
		`{"type":"gt","left":9007199254740993,"right":9007199254740992}`:           true,
		`{"type":"lte","left":9007199254740993,"right":9007199254740992}`:          false,
		`{"type":"gte","left":9007199254740992,"right":9007199254740993}`:          false,
		`{"type":"lt","left":-9007199254740993,"right":-9007199254740992}`:         true,
		`{"type":"eq","left":9007199254740993,"right":9007199254740992}`:           false,
		`{"type":"eq","left":1.50,"right":{"value":1.5}}`:                          true,
		`{"type":"ne","left":1e2,"right":100}`:                                     false,
		`{"type":"eq","left":[9007199254740993],"right":[9007199254740992]}`:       false,
		`{"type":"eq","left":[1.0,"a"],"right":[1,"a"]}`:                           true,
		`{"type":"ne","left":{"value":{"a":[1e2]}},"right":{"value":{"a":[100]}}}`: false,
		`{"type":"in","left":9007199254740993,"right":[9007199254740992]}`:         false,
		`{"type":"in","left":9007199254740993,"right":[1,9007199254740993.0]}`:     true,
		`{"type":"in","left":5.0,"right":["5"]}`:                                   true,
		`{"type":"eq","left":1,"right":"1"}`:                                       true,
		`{"type":"gt","left":1e999999999,"right":1e999999998}`:                     true,
		`{"type":"lt","left":1e-999999999,"right":0}`:                              false,
		`{"type":"in","left":1e999999999,"right":[1e999999998,10e999999998]}`:      true,
		`{"type":"contains","left":[1.0,2],"right":"1 2"}`:                         true,
	} {
		got, err := EvaluateCondition(json.RawMessage(cond), nil)
		require.NoError(t, err, cond)
		assert.Equal(t, want, got, cond)
	}
	assert.Less(t, time.Since(start), 5*time.Second)
}
