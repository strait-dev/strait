package conformance

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	workerv1 "strait/internal/workers/proto/workerv1"
)

func TestMatch(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		want, got string
		lenient   bool
		err       string
	}{
		"equal values":                              {want: `{"a":[1,{"b":"x"}]}`, got: `{"a":[1,{"b":"x"}]}`},
		"another value":                             {want: `{"a":1}`, got: `{"a":2}`, err: "m.a: want 1, got 2"},
		"a missing field":                           {want: `{"a":"{{_}}"}`, got: `{}`, err: "m.a is missing"},
		"a field that may be absent":                {want: `{"a":"{{_?}}"}`, got: `{}`},
		"an extra field":                            {want: `{}`, got: `{"a":1}`, err: "m.a is not in the session"},
		"an extra field where they are allowed":     {want: `{}`, got: `{"a":1}`, lenient: true},
		"the same value twice":                      {want: `{"a":"{{x}}","b":"{{x}}"}`, got: `{"a":1,"b":1}`},
		"two values for one name":                   {want: `{"a":"{{x}}","b":"{{x}}"}`, got: `{"a":1,"b":2}`, err: "m.b: want the x of this session, 1, got 2"},
		"absent where the name has a value":         {want: `{"a":"{{x}}","b":"{{x?}}"}`, got: `{"a":1}`, err: "m.b is missing"},
		"absent where the name has none":            {want: `{"a":"{{x?}}","b":"{{x?}}"}`, got: `{}`},
		"a list of another length":                  {want: `{"a":[1]}`, got: `{"a":[1,2]}`, err: "m.a: want a list of 1"},
		"another item of a list":                    {want: `{"a":[1,2]}`, got: `{"a":[1,3]}`, err: "m.a[1]: want 2, got 3"},
		"a value where an object belongs":           {want: `{"a":{}}`, got: `{"a":1}`, err: "m.a: want an object"},
		"a text that only looks like a placeholder": {want: `{"a":"{{x}} y"}`, got: `{"a":"z"}`, err: "m.a: want {{x}} y, got z"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var want, got any
			require.NoError(t, json.Unmarshal([]byte(tt.want), &want))
			require.NoError(t, json.Unmarshal([]byte(tt.got), &got))
			err := bindings{}.match("m", want, got, !tt.lenient)
			if tt.err == "" {
				assert.NoError(t, err)
			} else {
				assert.EqualError(t, err, tt.err)
			}
		})
	}
}

func TestUnknownField(t *testing.T) {
	t.Parallel()
	extra := protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1)
	registration := func(task *workerv1.InFlightTask) *workerv1.WorkerMessage {
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: &workerv1.WorkerRegistration{
			Metadata: map[string]string{"a": "b"}, InFlightTasks: []*workerv1.InFlightTask{{RunId: "r"}, task, {RunId: "r"}},
		}}}
	}

	t.Run("PROTO-048 a message of known fields passes", func(t *testing.T) {
		t.Parallel()
		assert.NoError(t, unknownField("", registration(&workerv1.InFlightTask{RunId: "r"}).ProtoReflect()))
	})
	t.Run("PROTO-048 a field inside a list is found", func(t *testing.T) {
		t.Parallel()
		task := &workerv1.InFlightTask{}
		task.ProtoReflect().SetUnknown(extra)
		assert.EqualError(t, unknownField("", registration(task).ProtoReflect()),
			"field 99 of registration.in_flight_tasks is not in the protocol")
	})
	t.Run("PROTO-048 a field beside the payload is found", func(t *testing.T) {
		t.Parallel()
		msg := heartbeat()
		msg.ProtoReflect().SetUnknown(extra)
		assert.EqualError(t, unknownField("", msg.ProtoReflect()), "field 99 of the message is not in the protocol")
	})
}
