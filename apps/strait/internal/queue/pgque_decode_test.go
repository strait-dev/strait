package queue

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDecodePgQueReadyEvent pins DB-028: the ready event carries the run id, and
// a payload that cannot be read is refused whole.
func TestDecodePgQueReadyEvent(t *testing.T) {
	t.Parallel()

	want := pgQueReadyEvent{RunID: "run-1", RouteKey: "http", Generation: 3, Priority: 5}
	valid := map[string]struct {
		payload string
		want    pgQueReadyEvent
	}{
		"what the encoder writes": {marshalPgQueReadyEventText(want), want},
		"spacing and member order as jsonb prints them": {
			`{"priority": 5, "route_key": "http", "generation": 3, "run_id": "run-1"}`, want,
		},
		"surrounding space": {"\n\t " + marshalPgQueReadyEventText(want) + " \r\n", want},
		"members the event does not have": {
			`{"v":2,"run_id":"run-1","trace":"a\"b","new":true,"gone":null,"off":false,"route_key":"http","generation":3,"priority":5}`, want,
		},
		"the last of a repeated member": {`{"run_id":"old","run_id":"run-1","route_key":"http","generation":3,"priority":5}`, want},
		"every escape": {
			`{"run_id":"\"\\\/\b\f\n\r\t\u0001☃"}`, pgQueReadyEvent{RunID: "\"\\/\b\f\n\r\t\x01☃"},
		},
		"the largest numbers": {
			`{"generation":9223372036854775807,"priority":-9223372036854775808}`,
			pgQueReadyEvent{Generation: math.MaxInt64, Priority: math.MinInt64},
		},
		"no members": {`{}`, pgQueReadyEvent{}},
	}
	for name, tt := range valid {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := decodePgQueReadyEvent(tt.payload)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	invalid := map[string]string{
		"empty":                       "",
		"not an object":               `["run-1"]`,
		"unquoted text":               "not-json",
		"truncated after a name":      `{"run_id"`,
		"truncated inside a string":   `{"run_id":"run-1`,
		"truncated before the close":  `{"run_id":"run-1"`,
		"trailing comma":              `{"run_id":"run-1",}`,
		"missing comma":               `{"run_id":"run-1" "generation":1}`,
		"missing colon":               `{"run_id" "run-1"}`,
		"text after the object":       `{"run_id":"run-1"}x`,
		"two objects":                 `{}{}`,
		"number for a string":         `{"run_id":1}`,
		"null for a string":           `{"run_id":null}`,
		"string for a number":         `{"generation":"1"}`,
		"fraction":                    `{"generation":1.5}`,
		"exponent":                    `{"generation":1e3}`,
		"leading zero":                `{"generation":01}`,
		"plus sign":                   `{"priority":+1}`,
		"bare minus":                  `{"priority":-}`,
		"number out of range":         `{"generation":9223372036854775808}`,
		"nested object":               `{"extra":{}}`,
		"unknown escape":              `{"run_id":"\x41"}`,
		"escape at the end":           `{"run_id":"\`,
		"short unicode escape":        `{"run_id":"\u12"}`,
		"bad unicode escape":          `{"run_id":"\uzzzz"}`,
		"half of a surrogate pair":    `{"run_id":"\ud800"}`,
		"raw control character":       "{\"run_id\":\"a\nb\"}",
		"control character in a name": "{\"run\x00id\":\"a\"}",
	}
	for name, payload := range invalid {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := decodePgQueReadyEvent(payload)
			require.ErrorIs(t, err, errPgQueReadyEventSyntax)
			assert.Zero(t, got)
		})
	}
}

// TestDecodePgQueReadyEventAllocatesNothing pins DB-028 for the hot path: a
// dequeue decodes every event of a batch, so the payloads the engine writes must
// decode without allocating.
//
//nolint:paralleltest // counts allocations, which other tests would add to
func TestDecodePgQueReadyEventAllocatesNothing(t *testing.T) {
	payload := marshalPgQueReadyEventText(pgQueReadyEvent{
		RunID:      "0192f0c1-7a2b-7c3d-8e4f-123456789abc",
		RouteKey:   pgQueWorkerRouteKey("0192f0c1-7a2b-7c3d-8e4f-5a6b7c8d9e0f", "critical", ""),
		Generation: 3,
		Priority:   5,
	})
	assert.Zero(t, testing.AllocsPerRun(100, func() {
		if _, err := decodePgQueReadyEvent(payload); err != nil {
			t.Error(err)
		}
	}))
}

// FuzzDecodePgQueReadyEventRoundTrip pins DB-028: every event the encoder writes
// reads back as it was, byte for byte.
func FuzzDecodePgQueReadyEventRoundTrip(f *testing.F) {
	f.Add("run-1", "http", int64(1), 0)
	f.Add("run-\"\\\n☃", "worker:p:<queue>&:e", int64(math.MinInt64), -3)
	f.Add("\x00\x1f\x7f\xff", "\b\f\r\t", int64(math.MaxInt64), math.MaxInt)
	f.Fuzz(func(t *testing.T, runID, routeKey string, generation int64, priority int) {
		want := pgQueReadyEvent{RunID: runID, RouteKey: routeKey, Generation: generation, Priority: priority}
		got, err := decodePgQueReadyEvent(marshalPgQueReadyEventText(want))
		require.NoError(t, err)
		require.Equal(t, want, got)
	})
}

// FuzzDecodePgQueReadyEventAgreesWithJSON pins DB-028: whatever the decoder
// accepts is valid JSON with the same four values.
func FuzzDecodePgQueReadyEventAgreesWithJSON(f *testing.F) {
	f.Add(`{"run_id":"run-1","route_key":"http","generation":1,"priority":0}`)
	f.Add(`{ "x" : true , "run_id" : "A" }`)
	f.Add(`{"generation":-0}`)
	f.Add(`{"run_id":"a",}`)
	f.Fuzz(func(t *testing.T, payload string) {
		got, err := decodePgQueReadyEvent(payload)
		if err != nil || !utf8.ValidString(payload) {
			return
		}
		decoder := json.NewDecoder(strings.NewReader(payload))
		decoder.UseNumber()
		var members map[string]any
		require.NoError(t, decoder.Decode(&members), "payload %q", payload)

		text := func(name string) string {
			value, _ := members[name].(string)
			return value
		}
		number := func(name string) int64 {
			value, ok := members[name].(json.Number)
			if !ok {
				return 0
			}
			n, err := strconv.ParseInt(value.String(), 10, 64)
			require.NoError(t, err)
			return n
		}
		require.Equal(t, text("run_id"), got.RunID)
		require.Equal(t, text("route_key"), got.RouteKey)
		require.Equal(t, number("generation"), got.Generation)
		require.EqualValues(t, number("priority"), got.Priority)
	})
}

var pgQueDecodeBenchmarkSink pgQueReadyEvent

func BenchmarkDecodePgQueReadyEvent(b *testing.B) {
	for _, bench := range []struct{ name, routeKey string }{
		{name: "http", routeKey: pgQueHTTPRouteKey},
		{name: "worker", routeKey: pgQueWorkerRouteKey("0192f0c1-7a2b-7c3d-8e4f-5a6b7c8d9e0f", "critical", "0192f0c1-7a2b-7c3d-8e4f-000000000001")},
	} {
		payload := marshalPgQueReadyEventText(pgQueReadyEvent{
			RunID:      "0192f0c1-7a2b-7c3d-8e4f-123456789abc",
			RouteKey:   bench.routeKey,
			Generation: 3,
			Priority:   5,
		})
		b.Run(bench.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				event, err := decodePgQueReadyEvent(payload)
				if err != nil {
					b.Fatal(err)
				}
				pgQueDecodeBenchmarkSink = event
			}
		})
	}
}
