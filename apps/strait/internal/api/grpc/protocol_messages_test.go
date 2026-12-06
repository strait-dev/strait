package grpc

import (
	"context"
	"math/rand/v2"
	"os/exec"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	workerv1 "strait/internal/api/grpc/proto/workerv1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const protocolSecretCanary = "canary-secret-value-7f3a"

func TestProtocolMessages(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-004 empty, blank and invalid UTF-8 entries in a registration are refused", func(t *testing.T) {
		t.Parallel()

		blank := []struct {
			name  string
			reg   *workerv1.WorkerRegistration
			field string
		}{
			{"empty worker id", &workerv1.WorkerRegistration{WorkerId: ""}, "worker_id"},
			{"tab worker id", &workerv1.WorkerRegistration{WorkerId: "\t"}, "worker_id"},
			{"empty queue", &workerv1.WorkerRegistration{WorkerId: "w", Queues: []string{""}}, "queue"},
			{"tab queue", &workerv1.WorkerRegistration{WorkerId: "w", Queues: []string{" \t "}}, "queue"},
		}
		for _, tc := range blank {
			err := validateRegistration(tc.reg)
			require.Error(t, err, tc.name)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), tc.name)
			assert.Contains(t, err.Error(), tc.field, tc.name)
		}

		// Field numbers: worker_id = 1, queues = 3.
		for _, field := range []protowire.Number{1, 3} {
			raw := protowire.AppendTag(nil, field, protowire.BytesType)
			raw = protowire.AppendBytes(raw, []byte{0xff, 0xfe, 'x'})
			var reg workerv1.WorkerRegistration
			err := proto.Unmarshal(raw, &reg)
			require.Error(t, err, "field %d must reject invalid UTF-8 on parse", field)
			assert.Contains(t, err.Error(), "UTF-8")
		}

		_, err := proto.Marshal(&workerv1.WorkerRegistration{WorkerId: string([]byte{0xff, 0xfe})})
		require.Error(t, err, "marshal must refuse invalid UTF-8 too")
	})

	t.Run("PROTO-006 the first message must be a registration and one table lists every state", func(t *testing.T) {
		t.Parallel()

		notRegistrations := map[string]*workerv1.WorkerMessage{
			"heartbeat": {Payload: &workerv1.WorkerMessage_Heartbeat{Heartbeat: &workerv1.Heartbeat{}}},
			"result":    {Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{RunId: "r"}}},
			"log":       {Payload: &workerv1.WorkerMessage_LogLine{LogLine: &workerv1.LogLine{RunId: "r"}}},
			"ack":       {Payload: &workerv1.WorkerMessage_Ack{Ack: &workerv1.Acknowledged{Id: "r"}}},
			"unset":     {},
		}
		for name, msg := range notRegistrations {
			_, err := workerRegistrationFromFirstMessage(msg)
			require.Error(t, err, name)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), name)
		}

		kinds := []workerMessageKind{
			workerMessageRegistration, workerMessageHeartbeat, workerMessageTaskResult,
			workerMessageLogLine, workerMessageAck, workerMessageUnknown,
		}
		want := map[workerStreamState]map[workerMessageKind]workerMessageRule{
			workerStreamAwaitingRegistration: {
				workerMessageRegistration: workerMessageHandle,
				workerMessageHeartbeat:    workerMessageRefuse,
				workerMessageTaskResult:   workerMessageRefuse,
				workerMessageLogLine:      workerMessageRefuse,
				workerMessageAck:          workerMessageRefuse,
				workerMessageUnknown:      workerMessageRefuse,
			},
			workerStreamRegistered: {
				workerMessageRegistration: workerMessageIgnore,
				workerMessageHeartbeat:    workerMessageHandle,
				workerMessageTaskResult:   workerMessageHandle,
				workerMessageLogLine:      workerMessageHandle,
				workerMessageAck:          workerMessageHandle,
				workerMessageUnknown:      workerMessageRefuse,
			},
		}
		for state, rules := range want {
			require.Len(t, workerMessageRules[state], len(kinds), "every kind has a rule in state %d", state)
			for _, kind := range kinds {
				assert.Equal(t, rules[kind], workerMessageRuleFor(state, kind), "state %d kind %s", state, kind)
			}
		}
		assert.Equal(t, workerMessageRefuse, workerMessageRuleFor(workerStreamState(99), workerMessageHeartbeat),
			"a state missing from the table refuses everything")
	})

	t.Run("PROTO-017 result error text is cut at a character boundary with a marker", func(t *testing.T) {
		t.Parallel()

		ascii := func(n int) string { return strings.Repeat("e", n) }
		assert.Equal(t, ascii(maxErrorMsgBytes), truncateWithMarker(ascii(maxErrorMsgBytes), maxErrorMsgBytes),
			"8192 bytes is kept whole")
		over := truncateWithMarker(ascii(maxErrorMsgBytes+1), maxErrorMsgBytes)
		assert.Len(t, over, maxErrorMsgBytes)
		assert.True(t, strings.HasSuffix(over, truncationMarker))

		// A three-byte character that straddles the cut must not be split.
		for offset := 0; offset < 4; offset++ {
			text := ascii(maxErrorMsgBytes-len(truncationMarker)-offset) + strings.Repeat("€", 40)
			cut := truncateWithMarker(text, maxErrorMsgBytes)
			assert.LessOrEqual(t, len(cut), maxErrorMsgBytes, "offset %d", offset)
			assert.True(t, utf8.ValidString(cut), "offset %d must stay valid UTF-8", offset)
			assert.True(t, strings.HasSuffix(cut, truncationMarker), "offset %d", offset)
			_, err := proto.Marshal(&workerv1.TaskResult{ErrorMessage: cut})
			assert.NoError(t, err, "protobuf refuses invalid UTF-8; a clean cut marshals")
		}
	})

	t.Run("PROTO-023 heartbeat timestamp has a unit and a range", func(t *testing.T) {
		t.Parallel()

		now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
		cases := []struct {
			name string
			ts   int64
			want bool
		}{
			{"unset", 0, true},
			{"now in seconds", now.Unix(), true},
			{"one day ahead", now.Add(24 * time.Hour).Unix(), true},
			{"just over one day ahead", now.Add(24*time.Hour + time.Second).Unix(), false},
			{"thirty days back", now.Add(-30 * 24 * time.Hour).Unix(), true},
			{"just over thirty days back", now.Add(-30*24*time.Hour - time.Second).Unix(), false},
			{"milliseconds sent as seconds", now.UnixMilli(), false},
			{"negative", -1, false},
		}
		for _, tc := range cases {
			assert.Equal(t, tc.want, heartbeatTimestampPlausible(tc.ts, now), tc.name)
			err := validateWorkerMessage(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{
				Heartbeat: &workerv1.Heartbeat{TimestampUnix: tc.ts},
			}}, now)
			if tc.want {
				assert.NoError(t, err, tc.name)
			} else {
				require.Error(t, err, tc.name)
				assert.Contains(t, err.Error(), "heartbeat.timestamp_unix", tc.name)
			}
		}
	})

	t.Run("PROTO-028 log line message is cut at a character boundary", func(t *testing.T) {
		t.Parallel()

		ascii := func(n int) string { return strings.Repeat("l", n) }
		assert.Equal(t, ascii(maxLogMessageBytes), truncateUTF8(ascii(maxLogMessageBytes), maxLogMessageBytes))
		assert.Len(t, truncateUTF8(ascii(maxLogMessageBytes+1), maxLogMessageBytes), maxLogMessageBytes)

		for offset := 0; offset < 4; offset++ {
			text := ascii(maxLogMessageBytes-offset) + strings.Repeat("\U0001F600", 8)
			cut := truncateUTF8(text, maxLogMessageBytes)
			assert.LessOrEqual(t, len(cut), maxLogMessageBytes, "offset %d", offset)
			assert.True(t, utf8.ValidString(cut), "offset %d", offset)
			_, err := proto.Marshal(&workerv1.LogLine{Message: cut})
			assert.NoError(t, err, "offset %d", offset)
		}
	})

	t.Run("PROTO-033 unknown fields and unknown oneof cases are ignored or refused, never a crash", func(t *testing.T) {
		t.Parallel()

		// An extra field on a known message: kept as an unknown field, parse succeeds.
		hb, err := proto.Marshal(&workerv1.Heartbeat{SlotsAvailable: 3})
		require.NoError(t, err)
		hb = protowire.AppendTag(hb, 99, protowire.VarintType)
		hb = protowire.AppendVarint(hb, 7)
		var parsed workerv1.Heartbeat
		require.NoError(t, proto.Unmarshal(hb, &parsed))
		assert.EqualValues(t, 3, parsed.SlotsAvailable)
		assert.NotEmpty(t, parsed.ProtoReflect().GetUnknown(), "the unknown field is kept for forward compatibility")

		// An unknown oneof case (field 99) decodes to an unset payload.
		raw := protowire.AppendTag(nil, 99, protowire.BytesType)
		raw = protowire.AppendBytes(raw, []byte("future message"))
		var msg workerv1.WorkerMessage
		require.NoError(t, proto.Unmarshal(raw, &msg))
		assert.Nil(t, msg.Payload)
		assert.Equal(t, workerMessageUnknown, workerMessageKindOf(&msg))

		err = validateWorkerMessage(&msg, time.Now())
		require.NoError(t, err, "field validation has nothing to check on an unset payload")
		assert.Equal(t, workerMessageRefuse, workerMessageRuleFor(workerStreamRegistered, workerMessageKindOf(&msg)))

		guard := newWorkerStreamGuard(nil)
		handle, closeErr := guard.admit(context.Background(), "w1", &msg)
		assert.False(t, handle)
		require.NoError(t, closeErr, "one unknown message does not close the stream")

		// A nil message and a nil case are the same refusal.
		assert.Equal(t, workerMessageUnknown, workerMessageKindOf(nil))
		assert.Equal(t, workerMessageUnknown, workerMessageKindOf(&workerv1.WorkerMessage{
			Payload: &workerv1.WorkerMessage_Heartbeat{},
		}))
	})

	t.Run("PROTO-034 an absent required field is refused by name and no error echoes a secret", func(t *testing.T) {
		t.Parallel()

		now := time.Now()
		cases := []struct {
			name  string
			msg   *workerv1.WorkerMessage
			field string
		}{
			{"result without run id", resultMessage(&workerv1.TaskResult{AssignmentId: protocolSecretCanary, Attempt: 1}), "task_result.run_id"},
			{"result without assignment id", resultMessage(&workerv1.TaskResult{RunId: "r", Attempt: 1}), "task_result.assignment_id"},
			{"result without attempt", resultMessage(&workerv1.TaskResult{RunId: "r", AssignmentId: protocolSecretCanary}), "task_result.attempt"},
			{"result with an oversize run id", resultMessage(&workerv1.TaskResult{
				RunId: protocolSecretCanary + strings.Repeat("x", maxRunIDLen), AssignmentId: "a", Attempt: 1,
			}), "task_result.run_id"},
			{"result with a negative duration", resultMessage(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1, DurationMs: -1}), "task_result.duration_ms"},
			{"log line without run id", &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_LogLine{
				LogLine: &workerv1.LogLine{Message: protocolSecretCanary},
			}}, "log_line.run_id"},
			{"ack without id", &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{Ack: &workerv1.Acknowledged{}}}, "ack.id"},
			{"heartbeat with negative credits", &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{
				Heartbeat: &workerv1.Heartbeat{SlotsAvailable: -1},
			}}, "heartbeat.slots_available"},
		}
		for _, tc := range cases {
			err := validateWorkerMessage(tc.msg, now)
			require.Error(t, err, tc.name)
			assert.Contains(t, err.Error(), tc.field, tc.name)
			assert.NotContains(t, err.Error(), protocolSecretCanary, "%s must not echo a value", tc.name)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), tc.name)
		}

		regErr := validateRegistration(&workerv1.WorkerRegistration{
			WorkerId: "w", Hostname: protocolSecretCanary + strings.Repeat("h", maxHostnameBytes),
		})
		require.Error(t, regErr)
		assert.Contains(t, regErr.Error(), "hostname")
		assert.NotContains(t, regErr.Error(), protocolSecretCanary)
	})

	t.Run("PROTO-036 time values are in range and each unit is pinned", func(t *testing.T) {
		t.Parallel()

		now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
		// Heartbeat: seconds. A value near 2^31 is the year 2038 and a value near
		// 2^53 is far beyond it; both are out of range.
		assert.True(t, heartbeatTimestampPlausible(now.Unix(), now))
		assert.False(t, heartbeatTimestampPlausible(1<<31, now))
		assert.False(t, heartbeatTimestampPlausible(1<<53, now))

		// Log line: milliseconds. Seconds sent as milliseconds and 2^53 are replaced
		// by server time.
		nowMs := now.UnixMilli()
		assert.Equal(t, nowMs-5000, sanitizeWorkerLogTimestamp(nowMs-5000, now))
		assert.Equal(t, nowMs, sanitizeWorkerLogTimestamp(now.Unix(), now))
		assert.Equal(t, nowMs, sanitizeWorkerLogTimestamp(1<<53, now))
		assert.Equal(t, nowMs, sanitizeWorkerLogTimestamp(1<<31, now))
	})

	t.Run("PROTO-042 buf lint passes on every proto file", func(t *testing.T) {
		t.Parallel()

		bufPath, err := exec.LookPath("buf")
		if err != nil {
			t.Skip("buf is not installed; the lint workflow runs buf lint")
		}
		cmd := exec.CommandContext(t.Context(), bufPath, "lint")
		cmd.Dir = "../../.."
		out, err := cmd.CombinedOutput()
		assert.NoError(t, err, "buf lint output: %s", out)
	})
}

func resultMessage(tr *workerv1.TaskResult) *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: tr}}
}

// protoGen builds random valid messages from a fixed seed, so a failing value
// reproduces.
type protoGen struct{ r *rand.Rand }

func newProtoGen(seed uint64) *protoGen {
	return &protoGen{r: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

func (g *protoGen) str() string {
	alphabet := []rune("abcXYZ019 _-/é€\U0001F600\n\t\"\\")
	n := g.r.IntN(24)
	out := make([]rune, n)
	for i := range out {
		out[i] = alphabet[g.r.IntN(len(alphabet))]
	}
	return string(out)
}

func (g *protoGen) strs() []string {
	n := g.r.IntN(4)
	out := make([]string, n)
	for i := range out {
		out[i] = g.str()
	}
	return out
}

func (g *protoGen) bytes() []byte {
	n := g.r.IntN(32)
	if n == 0 {
		return nil
	}
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(g.r.IntN(256))
	}
	return out
}

func (g *protoGen) i32() int32 { return int32(g.r.Uint32()) }
func (g *protoGen) i64() int64 { return int64(g.r.Uint64()) }

func (g *protoGen) meta() map[string]string {
	n := g.r.IntN(3)
	if n == 0 {
		return nil
	}
	out := make(map[string]string, n)
	for range n {
		out[g.str()] = g.str()
	}
	return out
}

func (g *protoGen) inFlight() []*workerv1.InFlightTask {
	n := g.r.IntN(3)
	out := make([]*workerv1.InFlightTask, n)
	for i := range out {
		out[i] = &workerv1.InFlightTask{
			RunId: g.str(), Status: g.str(), ErrorMessage: g.str(), OutputJson: g.bytes(),
			AssignmentId: g.str(), Attempt: g.i32(),
		}
	}
	return out
}

func (g *protoGen) registration() *workerv1.WorkerRegistration {
	return &workerv1.WorkerRegistration{
		WorkerId: g.str(), Name: g.str(), Queues: g.strs(), JobSlugs: g.strs(), SdkVersion: g.str(),
		SdkLanguage: g.str(), Hostname: g.str(), SlotsTotal: g.i32(), SlotsAvailable: g.i32(),
		InFlightTasks: g.inFlight(), Metadata: g.meta(),
	}
}

func (g *protoGen) assignment() *workerv1.TaskAssignment {
	return &workerv1.TaskAssignment{
		RunId: g.str(), JobSlug: g.str(), Queue: g.str(), PayloadJson: g.bytes(), TimeoutSecs: g.i32(),
		RunTokenJwt: g.str(), HmacSignature: g.str(), HmacTimestamp: g.str(), Metadata: g.meta(),
		AssignmentId: g.str(), Attempt: g.i32(),
	}
}

func (g *protoGen) result() *workerv1.TaskResult {
	return &workerv1.TaskResult{
		RunId: g.str(), Status: g.str(), OutputJson: g.bytes(), ErrorMessage: g.str(),
		DurationMs: g.i64(), AssignmentId: g.str(), Attempt: g.i32(),
	}
}

func (g *protoGen) heartbeat() *workerv1.Heartbeat {
	return &workerv1.Heartbeat{SlotsAvailable: g.i32(), TimestampUnix: g.i64()}
}

func (g *protoGen) logLine() *workerv1.LogLine {
	return &workerv1.LogLine{RunId: g.str(), Level: g.str(), Message: g.str(), TimestampUnixMs: g.i64()}
}

func (g *protoGen) cancel() *workerv1.CancelTask {
	return &workerv1.CancelTask{RunId: g.str(), Reason: g.str()}
}

func (g *protoGen) ack() *workerv1.Acknowledged { return &workerv1.Acknowledged{Id: g.str()} }

func (g *protoGen) workerMessage() *workerv1.WorkerMessage {
	switch g.r.IntN(5) {
	case 0:
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: g.registration()}}
	case 1:
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Heartbeat{Heartbeat: g.heartbeat()}}
	case 2:
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: g.result()}}
	case 3:
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_LogLine{LogLine: g.logLine()}}
	default:
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{Ack: g.ack()}}
	}
}

func (g *protoGen) serverMessage() *workerv1.ServerMessage {
	switch g.r.IntN(3) {
	case 0:
		return &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: g.assignment()}}
	case 1:
		return &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_CancelTask{CancelTask: g.cancel()}}
	default:
		return &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Ack{Ack: g.ack()}}
	}
}

// requireRoundTrip asserts that binary and JSON encodings both return an equal
// message.
func requireRoundTrip[T proto.Message](t *testing.T, in T, fresh func() T) {
	t.Helper()
	bin, err := proto.Marshal(in)
	require.NoError(t, err)
	fromBin := fresh()
	require.NoError(t, proto.Unmarshal(bin, fromBin))
	require.True(t, proto.Equal(in, fromBin), "binary round trip changed %v", in)

	js, err := protojson.Marshal(in)
	require.NoError(t, err)
	fromJSON := fresh()
	require.NoError(t, protojson.Unmarshal(js, fromJSON))
	require.True(t, proto.Equal(in, fromJSON), "json round trip changed %v", in)
}

const roundTripValuesPerType = 1000

func TestWorkerMessageRoundTrip(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-032 marshal then unmarshal is the identity for every message type", func(t *testing.T) {
		t.Parallel()

		g := newProtoGen(32)
		for range roundTripValuesPerType {
			requireRoundTrip(t, g.workerMessage(), func() *workerv1.WorkerMessage { return &workerv1.WorkerMessage{} })
			requireRoundTrip(t, g.serverMessage(), func() *workerv1.ServerMessage { return &workerv1.ServerMessage{} })
			requireRoundTrip(t, g.registration(), func() *workerv1.WorkerRegistration { return &workerv1.WorkerRegistration{} })
			requireRoundTrip(t, g.assignment(), func() *workerv1.TaskAssignment { return &workerv1.TaskAssignment{} })
			requireRoundTrip(t, g.result(), func() *workerv1.TaskResult { return &workerv1.TaskResult{} })
			requireRoundTrip(t, g.heartbeat(), func() *workerv1.Heartbeat { return &workerv1.Heartbeat{} })
			requireRoundTrip(t, g.logLine(), func() *workerv1.LogLine { return &workerv1.LogLine{} })
			requireRoundTrip(t, g.cancel(), func() *workerv1.CancelTask { return &workerv1.CancelTask{} })
			requireRoundTrip(t, g.ack(), func() *workerv1.Acknowledged { return &workerv1.Acknowledged{} })
			for _, in := range g.inFlight() {
				requireRoundTrip(t, in, func() *workerv1.InFlightTask { return &workerv1.InFlightTask{} })
			}
		}
	})

	t.Run("WRK-097 assignment and result messages round-trip and invalid shapes are refused", func(t *testing.T) {
		t.Parallel()

		g := newProtoGen(97)
		for range roundTripValuesPerType {
			requireRoundTrip(t, g.assignment(), func() *workerv1.TaskAssignment { return &workerv1.TaskAssignment{} })
			requireRoundTrip(t, g.result(), func() *workerv1.TaskResult { return &workerv1.TaskResult{} })
		}

		// A varint where a string belongs is kept as an unknown field and leaves
		// the field unset, so field validation refuses the message. The JSON form
		// refuses the swapped type outright.
		var tr workerv1.TaskResult
		wrongType := protowire.AppendTag(nil, 1, protowire.VarintType)
		wrongType = protowire.AppendVarint(wrongType, 5)
		require.NoError(t, proto.Unmarshal(wrongType, &tr))
		require.Empty(t, tr.RunId)
		require.Error(t, validateWorkerMessage(resultMessage(&tr), time.Now()))
		require.Error(t, protojson.Unmarshal([]byte(`{"runId": 5}`), &workerv1.TaskResult{}))

		// A truncated length-delimited field and invalid UTF-8 are refused on parse.
		tr.Reset()
		truncated := protowire.AppendTag(nil, 1, protowire.BytesType)
		truncated = protowire.AppendVarint(truncated, 50)
		truncated = append(truncated, 'a', 'b')
		require.Error(t, proto.Unmarshal(truncated, &tr))
		invalidUTF8 := protowire.AppendTag(nil, 4, protowire.BytesType)
		invalidUTF8 = protowire.AppendBytes(invalidUTF8, []byte{0xc3, 0x28})
		require.Error(t, proto.Unmarshal(invalidUTF8, &tr))

		// Shapes that parse but fail field validation.
		now := time.Now()
		for _, bad := range []*workerv1.TaskResult{
			{RunId: "", AssignmentId: "a", Attempt: 1},
			{RunId: "r", AssignmentId: "", Attempt: 1},
			{RunId: "r", AssignmentId: "a", Attempt: 0},
			{RunId: "r", AssignmentId: "a", Attempt: -3},
		} {
			require.Error(t, validateWorkerMessage(resultMessage(bad), now))
		}
		require.NoError(t, validateWorkerMessage(resultMessage(&workerv1.TaskResult{RunId: "r", AssignmentId: "a", Attempt: 1}), now))
	})
}

// FuzzWorkerMessageRoundTrip checks that any bytes that parse as a worker
// message re-encode to an equal message, and that classification and field
// validation never panic.
func FuzzWorkerMessageRoundTrip(f *testing.F) {
	g := newProtoGen(1)
	for range 16 {
		b, err := proto.Marshal(g.workerMessage())
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		var msg workerv1.WorkerMessage
		if err := proto.Unmarshal(data, &msg); err != nil {
			return
		}
		out, err := proto.Marshal(&msg)
		require.NoError(t, err)
		var again workerv1.WorkerMessage
		require.NoError(t, proto.Unmarshal(out, &again))
		require.True(t, proto.Equal(&msg, &again))
		_ = workerMessageKindOf(&msg)
		_ = validateWorkerMessage(&msg, time.Now())
	})
}
