package workflows

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A wait of customer code may not name an event key only the server writes: a run waits on spawn-await:<child>
// for a child it started, so such a wait could end with the child of another run. The public event routes refuse
// these keys (EVT-355); a wait of a workflow refuses them too, alone and in a select.
func TestWaitRefusesServerEventKeys(t *testing.T) {
	t.Parallel()
	key := domain.SpawnAwaitEventKeyPrefix + "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"

	t.Run("EVT-355 an event wait on a key of the server is refused", func(t *testing.T) {
		t.Parallel()
		_, err := parseWait(domain.StepTypeWaitForEvent, json.RawMessage(`{"event":"`+key+`"}`), "steps[0].wait")
		require.NotNil(t, err)
		assert.Equal(t, CodeBadRequest, err.Code)
		assert.Equal(t, "steps[0].wait.event", err.Field)
	})

	t.Run("EVT-355 a select branch waiting on a key of the server is refused", func(t *testing.T) {
		t.Parallel()
		err := checkWaitSave(selectSave(`{"a":{"event":"` + key + `"},"b":{"ms":5}}`))
		require.NotNil(t, err)
		assert.Equal(t, "steps[0].branches.a.event", err.Field)
		assert.Contains(t, err.Message, domain.SpawnAwaitEventKeyPrefix)
	})

	t.Run("EVT-355 a key that only holds the prefix later is the customer's", func(t *testing.T) {
		t.Parallel()
		spec, err := parseWait(domain.StepTypeWaitForEvent, json.RawMessage(`{"event":"order:spawn-await:1"}`), "steps[0].wait")
		require.Nil(t, err)
		assert.Equal(t, "order:spawn-await:1", spec.EventKey)
	})

	for name, body := range map[string]string{
		"EVT-355 a save of such a wait is refused before it reaches the store":   `{"steps":[{"name":"e","type":"wait_for_event","state":"waiting","wait":{"event":"` + key + `"}}]}`,
		"EVT-355 a save of such a select is refused before it reaches the store": `{"steps":[{"name":"d","type":"select","state":"waiting","branches":{"a":{"event":"` + key + `"},"b":{"ms":5}}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := &fuzzSaveStore{}
			h := stepRouter(NewSaver(db))
			rec := postBody(t, h, strings.NewReader(body), int64(len(body)))
			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), CodeBadRequest)
			saves, opens := db.take()
			assert.Empty(t, saves)
			assert.Empty(t, opens)
		})
	}
}

// The filter of an event wait is a jsonb column, and the input of an invoke is the jsonb payload of the child run.
// jsonb refuses valid JSON that a step result (json) keeps: the escape of a NUL, half of a surrogate pair, a number
// past the range of a double. Before, such a save failed in the statement with 500, and the client sent it again
// for ever. Each is refused with bad_request at its field, as the save of any other bad value is.
func TestWaitRefusesValuesJSONBCannotHold(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, kind, wait, field string }{
		{"PROTO-035 a filter with the escape of a NUL", "wait_for_event", `{"event":"e","filter":{"a":"\u0000"}}`, "steps[0].wait.filter"},
		{"PROTO-035 a filter with half of a surrogate pair", "wait_for_event", `{"event":"e","filter":{"a":"\ud800"}}`, "steps[0].wait.filter"},
		{"PROTO-035 a filter with a number out of range", "wait_for_event", `{"event":"e","filter":{"a":1e400}}`, "steps[0].wait.filter"},
		{"PROTO-035 an invoke input with a lone low surrogate", "invoke", `{"invoke":{"kind":"job","slug":"s"},"input":{"s":"\udc00"}}`, "steps[0].wait.input"},
		{"PROTO-035 an invoke input with the escape of a NUL in a key", "invoke", `{"invoke":{"kind":"job","slug":"s"},"input":{"\u0000":1}}`, "steps[0].wait.input"},
		{"PROTO-035 an invoke of a slug with a NUL", "invoke", `{"invoke":{"kind":"job","slug":"s\u0000"}}`, "steps[0].wait.invoke.slug"},
		{"PROTO-035 an invoke of a version with a control character", "invoke", `{"invoke":{"kind":"job","slug":"s","version":"1\n"}}`, "steps[0].wait.invoke.version"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			db := &fuzzSaveStore{}
			h := stepRouter(NewSaver(db))
			body := `{"steps":[{"name":"w","type":"` + c.kind + `","state":"waiting","wait":` + c.wait + `}]}`
			rec := postBody(t, h, strings.NewReader(body), int64(len(body)))
			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			var answer ErrorBody
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
			assert.Equal(t, CodeBadRequest, answer.Error.Code)
			assert.Equal(t, c.field, answer.Error.Field)
			_, opens := db.take()
			assert.Empty(t, opens, "nothing reaches the statement")
		})
	}

	t.Run("PROTO-035 a paired surrogate and an escaped quote stay storable", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, checkJSONB(json.RawMessage(`{"a":"\ud83d\ude00","b":"\"\\u0000\"","c":1e300}`)))
	})

	t.Run("PROTO-035 a select branch with a filter or an input jsonb refuses is refused", func(t *testing.T) {
		t.Parallel()
		err := checkWaitSave(selectSave(`{"a":{"event":"e","filter":{"x":"\u0000"}}}`))
		require.NotNil(t, err)
		assert.Equal(t, "steps[0].branches.a.filter", err.Field)
		err = checkWaitSave(selectSave(`{"a":{"invoke":{"kind":"job","slug":"s"},"input":"\udc00"}}`))
		require.NotNil(t, err)
		assert.Equal(t, "steps[0].branches.a.input", err.Field)
	})
}
