package workflowclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// p530Drive makes the calls of one run against one fake Strait, as serve() gets them: each call carries the journal
// the fake holds, the way Strait sends it, and a new call needs a new code.
type p530Drive struct {
	t    *testing.T
	base jsontext.Value
	fake *fakeStrait
	api  *httptest.Server
	ran  *ranRecorder
	// extra are fields of the call that a test sets besides its journal, such as the input and the limits.
	extra map[string]jsontext.Value
}

func newP530Drive(t *testing.T, script straitScript) *p530Drive {
	t.Helper()
	var file struct {
		Call jsontext.Value `json:"call"`
	}
	loadVectors(t, "flows.json", &file)
	fake := newFakeStrait(script, flowRunToken, nil)
	api := httptest.NewServer(fake)
	t.Cleanup(api.Close)
	return &p530Drive{t: t, base: file.Call, fake: fake, api: api, ran: &ranRecorder{}}
}

// call makes one call with the journal as the fake holds it now, running code, and returns the outcome.
func (d *p530Drive) call(code func(c *Context, in jsontext.Value) (any, error)) Outcome {
	d.t.Helper()
	journal := d.fake.journalRows()
	if journal == nil {
		journal = []Row{}
	}
	rows, err := json.Marshal(journal)
	require.NoError(d.t, err)
	steps, err := json.Marshal(len(journal))
	require.NoError(d.t, err)
	fields := map[string]jsontext.Value{"journal": rows, "steps": steps}
	maps.Copy(fields, d.extra)
	over, err := json.Marshal(fields)
	require.NoError(d.t, err)
	body := mergeCall(d.t, d.base, over)
	var parsed Call
	require.NoError(d.t, decode(body, &parsed))

	handler := NewHandler(Options{
		Secrets: []string{flowSecret}, API: d.api.URL, HTTPClient: d.api.Client(), CodeVersion: "v1",
		Workflows: map[string]Workflow{"flow": func(c *Context, in jsontext.Value) (any, error) { return code(c, in) }},
	})
	status, _, answer := serveSigned(d.t, handler, parsed.RunID, body, time.Now())
	require.Equal(d.t, http.StatusOK, status, string(answer))
	var outcome Outcome
	require.NoError(d.t, decode(answer, &outcome), string(answer))
	return outcome
}

// vectorCase returns the case of flows.json that starts with prefix.
func p530VectorCase(t *testing.T, prefix string) (jsontext.Value, flowCase) {
	t.Helper()
	var file struct {
		Call  jsontext.Value `json:"call"`
		Cases []flowCase     `json:"cases"`
	}
	loadVectors(t, "flows.json", &file)
	for i := range file.Cases {
		tc := file.Cases[i]
		if len(tc.Name) >= len(prefix) && tc.Name[:len(prefix)] == prefix {
			return file.Call, tc
		}
	}
	require.FailNow(t, "no case of flows.json starts with "+prefix)
	return nil, flowCase{}
}

// counter counts how often a function ran, by name, across calls.
type p530Counter struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *p530Counter) add(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[string]int{}
	}
	c.n[name]++
	return c.n[name]
}

func (c *p530Counter) get(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[name]
}

// WFL-012: a run whose first step is saved replays it without calling its function: the counter of the function
// stays at 1 across replays, and the second step runs once, in the call that meets it.
func TestStepRun_WFL012_AReplayReturnsTheSavedResultWithoutCallingTheFunction(t *testing.T) {
	t.Parallel()
	t.Run("WFL-012 the vector of flows.json", func(t *testing.T) {
		t.Parallel()
		base, tc := p530VectorCase(t, "WFL-012 ")
		runFlow(t, base, tc)
	})

	t.Run("WFL-012 the counter of the function stays at 1 across replays", func(t *testing.T) {
		t.Parallel()
		d := newP530Drive(t, straitScript{})
		var count p530Counter
		charge := func(c *Context) (jsontext.Value, error) {
			return c.Run("charge", func(context.Context, StepInfo) (any, error) {
				count.add("charge")
				return map[string]string{"id": "ch_1"}, nil
			})
		}

		first := d.call(func(c *Context, _ jsontext.Value) (any, error) { return charge(c) })
		require.Equal(t, OutcomeCompleted, first.Outcome)
		require.Equal(t, 1, count.get("charge"), "the first call runs the function once")
		rows := d.fake.journalRows()
		require.Len(t, rows, 1)
		assert.Equal(t, stateCompleted, rows[0].State)

		for range 3 {
			out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
				saved, err := charge(c)
				if err != nil {
					return nil, err
				}
				email, err := c.Run("email", func(context.Context, StepInfo) (any, error) {
					count.add("email")
					return "sent", nil
				})
				if err != nil {
					return nil, err
				}
				return []jsontext.Value{saved, email}, nil
			})
			require.Equal(t, OutcomeCompleted, out.Outcome)
			assertJSONEqual(t, jsontext.Value(`[{"id":"ch_1"},"sent"]`), out.Output, "the saved result comes back")
		}
		assert.Equal(t, 1, count.get("charge"), "three replays never called the function of the saved step")
		assert.Equal(t, 1, count.get("email"), "the second step ran once, in the first call that met it")
	})
}

// WFL-013: two step.run("send") calls in one workflow are the rows (send, 0) and (send, 1), with their own keys,
// and a replay gives each call its own result.
func TestStepRun_WFL013_ARepeatedNameGivesEachCallItsOwnRow(t *testing.T) {
	t.Parallel()
	d := newP530Drive(t, straitScript{})
	var count p530Counter
	code := func(c *Context, _ jsontext.Value) (any, error) {
		out := make([]jsontext.Value, 0, 2)
		for range 2 {
			value, err := c.Run("send", func(context.Context, StepInfo) (any, error) {
				return "mail-" + string(rune('0'+count.add("send"))), nil
			})
			if err != nil {
				return nil, err
			}
			out = append(out, value)
		}
		return out, nil
	}

	first := d.call(code)
	require.Equal(t, OutcomeCompleted, first.Outcome)
	assertJSONEqual(t, jsontext.Value(`["mail-1","mail-2"]`), first.Output, "the two calls ran")
	rows := d.fake.journalRows()
	require.Len(t, rows, 2)
	counters := []int{rows[0].Counter, rows[1].Counter}
	assert.ElementsMatch(t, []int{0, 1}, counters, "the rows are (send, 0) and (send, 1)")
	assert.NotEqual(t, Key("", "send", 0), Key("", "send", 1))

	for range 2 {
		replay := d.call(code)
		require.Equal(t, OutcomeCompleted, replay.Outcome)
		assertJSONEqual(t, jsontext.Value(`["mail-1","mail-2"]`), replay.Output, "each call gets its own saved result")
	}
	assert.Equal(t, 2, count.get("send"), "no replay ran a function again")
}

// WFL-014: a function that throws an error without a type is a failed try. It is saved failed with the message
// and the next try is the same step with the same key and an attempt that is one higher.
func TestStepRun_WFL014_AFailedTryIsTriedAgainWithTheSameKey(t *testing.T) {
	t.Parallel()
	d := newP530Drive(t, straitScript{Tries: map[string]int{"charge": 3}})
	var keys []string
	var attempts []int
	out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
		return c.Run("charge", func(_ context.Context, step StepInfo) (any, error) {
			keys, attempts = append(keys, step.Key), append(attempts, step.Attempt)
			if step.Attempt == 1 {
				return nil, errors.New("card network down")
			}
			return "ok", nil
		})
	})
	require.Equal(t, OutcomeCompleted, out.Outcome)
	assert.Equal(t, []int{1, 2}, attempts)
	require.Len(t, keys, 2)
	assert.Equal(t, keys[0], keys[1], "the retry sends the same idempotency key")
	rows := d.fake.journalRows()
	require.Len(t, rows, 1)
	assert.Equal(t, stateCompleted, rows[0].State)
	assert.Equal(t, 2, rows[0].Attempt, "the attempt of the row went up by one")

	_, saves, _, _ := d.fake.snapshot()
	require.Len(t, saves, 2)
	first := withoutTook(t, saves[0])
	assertJSONEqual(t, jsontext.Value(`{"met":0,"steps":[{"name":"charge","type":"run","state":"failed","error":{"message":"card network down"}}]}`), first, "the failed try is saved first")
}

// WFL-017: the key of a step is the same in every try of the step and in every call that runs a try of it, and it
// differs between steps and between the counters of one name.
func TestStepRun_WFL017_TheKeyIsTheSameForEveryTryAndDiffersBetweenSteps(t *testing.T) {
	t.Parallel()
	d := newP530Drive(t, straitScript{Tries: map[string]int{"charge": 3}, RetryInMS: map[string]int64{"charge": 60000}})
	var mu sync.Mutex
	keys := map[string][]string{}
	record := func(label, key string) {
		mu.Lock()
		defer mu.Unlock()
		keys[label] = append(keys[label], key)
	}
	code := func(c *Context, _ jsontext.Value) (any, error) {
		if _, err := c.Run("charge", func(_ context.Context, step StepInfo) (any, error) {
			record("charge", step.Key)
			if step.Attempt < 3 {
				return nil, errors.New("busy")
			}
			return "ok", nil
		}); err != nil {
			return nil, err
		}
		for _, label := range []string{"send#0", "send#1"} {
			if _, err := c.Run("send", func(_ context.Context, step StepInfo) (any, error) {
				record(label, step.Key)
				return label, nil
			}); err != nil {
				return nil, err
			}
		}
		return "done", nil
	}

	// The first call ends waiting for the second try, which Strait says may start in a minute.
	require.Equal(t, OutcomeWaiting, d.call(code).Outcome)
	// Strait lets the next try start now: each call runs one try, whatever call it is.
	for range 2 {
		rows := d.fake.journalRows()
		for i := range rows {
			if rows[i].Name == "charge" && rows[i].State == stateRunning {
				zero := int64(0)
				rows[i].RetryInMS = &zero
				d.fake.put(rows[i])
			}
		}
		d.fake.script.RetryInMS = nil
		d.call(code)
	}

	require.Len(t, keys["charge"], 3, "three tries of one step in three calls")
	assert.Equal(t, keys["charge"][0], keys["charge"][1])
	assert.Equal(t, keys["charge"][1], keys["charge"][2], "the same key in every try and every call")
	require.Len(t, keys["send#0"], 1)
	require.Len(t, keys["send#1"], 1)
	all := map[string]bool{keys["charge"][0]: true, keys["send#0"][0]: true, keys["send#1"][0]: true}
	assert.Len(t, all, 3, "steps and counters of one name have keys of their own")
}

// WFL-018: a result of null, an empty object, an empty list, an empty string, zero or false is saved and replayed
// as the same value. The client has no undefined: it is a value of the language of the SDK (strait-ts, P6).
func TestStepRun_WFL018_EmptyResultsReplayAsTheSameValue(t *testing.T) {
	t.Parallel()
	values := map[string]any{
		"null":   nil,
		"object": map[string]any{},
		"list":   []any{},
		"string": "",
		"zero":   0,
		"false":  false,
	}
	for name, value := range values {
		t.Run("WFL-018 "+name, func(t *testing.T) {
			t.Parallel()
			d := newP530Drive(t, straitScript{})
			var count p530Counter
			code := func(c *Context, _ jsontext.Value) (any, error) {
				return c.Run("step", func(context.Context, StepInfo) (any, error) {
					count.add("step")
					return value, nil
				})
			}
			first := d.call(code)
			require.Equal(t, OutcomeCompleted, first.Outcome)
			replay := d.call(code)
			require.Equal(t, OutcomeCompleted, replay.Outcome)
			assert.Equal(t, 1, count.get("step"))
			assert.JSONEq(t, string(first.Output), string(replay.Output), "the saved value is what the code saw")
			rows := d.fake.journalRows()
			require.Len(t, rows, 1)
			assert.Equal(t, stateCompleted, rows[0].State)
			assert.NotNil(t, rows[0].Result, "a null result is saved as the value null, not as no result")
		})
	}
}

// WFL-019: a value that cannot become JSON fails the step with strait.not_json before anything is saved as
// completed, and the step is not tried again. A BigInt or a circular object is a value of strait-ts (P6); the
// values of Go that JSON cannot hold are NaN, a channel and a cycle.
func TestStepRun_WFL019_AValueThatCannotBecomeJSONFailsTheStepBeforeASave(t *testing.T) {
	t.Parallel()
	cycle := map[string]any{}
	cycle["self"] = cycle
	for name, value := range map[string]any{
		"NaN":     math.NaN(),
		"channel": make(chan int),
		"cycle":   cycle,
	} {
		t.Run("WFL-019 "+name, func(t *testing.T) {
			t.Parallel()
			d := newP530Drive(t, straitScript{Tries: map[string]int{"step": 3}})
			var count p530Counter
			out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
				return c.Run("step", func(context.Context, StepInfo) (any, error) {
					count.add("step")
					return value, nil
				})
			})
			require.Equal(t, OutcomeFailed, out.Outcome)
			require.NotNil(t, out.Error)
			assert.Equal(t, TypeNotJSON, out.Error.Type) //nolint:testifylint // a string constant, not JSON
			assert.Equal(t, 1, count.get("step"), "the error says retry false, so the step is not run again")
			for _, row := range d.fake.journalRows() {
				assert.NotEqual(t, stateCompleted, row.State, "no row is completed")
				assert.Nil(t, row.Result)
			}
		})
	}
}

// WFL-052: a saved result in object storage whose bytes do not match the hash of its reference is refused by the
// client: the code gets strait.value_unavailable, the next step does not run and nothing is saved, so the run does
// not advance on a wrong value.
func TestStepRun_WFL052_AValueThatDoesNotMatchItsHashIsRefused(t *testing.T) {
	t.Parallel()
	d := newP530Drive(t, straitScript{})
	good := []byte(`"original-value"`)
	sum := sha256.Sum256(good)
	d.fake.values["values/v1"] = []byte(`"0riginal-value"`) // the same size, other bytes
	d.fake.put(Row{
		Name: "big", Type: typeRun, State: stateCompleted,
		ResultRef: &ValueRef{Key: "values/v1", Size: int64(len(good)), SHA256: hex.EncodeToString(sum[:])},
	})

	var count p530Counter
	out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
		if _, err := c.Run("big", func(context.Context, StepInfo) (any, error) {
			count.add("big")
			return "again", nil
		}); err != nil {
			return nil, err
		}
		return c.Run("next", func(context.Context, StepInfo) (any, error) {
			count.add("next")
			return "next", nil
		})
	})
	require.Equal(t, OutcomeFailed, out.Outcome)
	require.NotNil(t, out.Error)
	assert.Equal(t, TypeValueUnavailable, out.Error.Type)
	assert.Zero(t, count.get("big"), "the saved step is not run again to get a value")
	assert.Zero(t, count.get("next"), "the run does not advance on a wrong value")
	_, saves, _, _ := d.fake.snapshot()
	assert.Empty(t, saves, "nothing was saved")
}

// WFL-060: an error whose message is larger than 256 KB is cut to 64 KiB before it is saved: its data goes first,
// then the message is cut at a character, and the saved error is marked cut.
func TestStepRun_WFL060_ALargeErrorIsCutBeforeItIsSaved(t *testing.T) {
	t.Parallel()
	d := newP530Drive(t, straitScript{})
	message := strings.Repeat("é", 150<<10) // 300 KiB
	require.Greater(t, len(message), 256<<10)
	out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
		return c.Run("step", func(context.Context, StepInfo) (any, error) {
			return nil, &Error{Type: "too_big", Message: message, Retry: new(false), Data: jsontext.Value(`{"a":1}`)}
		})
	})
	require.Equal(t, OutcomeFailed, out.Outcome)
	rows := d.fake.journalRows()
	require.Len(t, rows, 1)
	require.NotNil(t, rows[0].Error)
	saved := rows[0].Error
	assert.True(t, saved.Cut, "the error is marked cut")
	assert.Nil(t, saved.Data, "the data goes first")
	assert.LessOrEqual(t, len(saved.Type)+len(saved.Message), maxErrorBytes, "at most 64 KiB")
	assert.True(t, utf8.ValidString(saved.Message), "cut at a character")
	assert.True(t, strings.HasPrefix(message, saved.Message))
}

// WFL-045: random edits to a journal and to the shape of the code, from a fixed seed. Code that is the code of the
// journal meets every row and runs no function: no false mismatch. Code that lost a name the journal has, or that
// renamed it, meets fewer rows than the journal holds, which is what the end check of Strait turns into
// code_changed (TestEndOfCodeChecks, WFL-036); a swap of two saved steps is no change, as names decide.
func TestReplay_WFL045_RandomEditsToAJournalAndACodeShape(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(530, 45))
	for seed := range 150 {
		count := 1 + rng.IntN(6)
		saved := make([]string, count)
		for i := range saved {
			saved[i] = "step-" + strconv.Itoa(i)
		}
		code := slices.Clone(saved)
		edit := rng.IntN(4)
		switch edit {
		case 1: // a name is gone from the code
			drop := rng.IntN(count)
			code = slices.Delete(code, drop, drop+1)
		case 2: // a name is changed
			code[rng.IntN(count)] += "-renamed"
		case 3: // the order is changed
			rng.Shuffle(len(code), func(i, j int) { code[i], code[j] = code[j], code[i] })
		}

		d := newP530Drive(t, straitScript{})
		for _, name := range saved {
			d.fake.put(Row{Name: name, Type: typeRun, State: stateCompleted, Result: jsontext.Value(strconv.Quote("saved " + name))})
		}
		var count2 p530Counter
		out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
			for _, name := range code {
				if _, err := c.Run(name, func(context.Context, StepInfo) (any, error) {
					count2.add(name)
					return "new", nil
				}); err != nil {
					return nil, err
				}
			}
			return "done", nil
		})

		label := "seed " + strconv.Itoa(seed)
		switch edit {
		case 0, 3:
			require.Equal(t, OutcomeCompleted, out.Outcome, label)
			require.NotNil(t, out.Met, label)
			assert.Equal(t, len(saved), *out.Met, "%s: every row is met: no false mismatch", label)
			for _, name := range saved {
				assert.Zero(t, count2.get(name), "%s: %s is replayed, not run", label, name)
			}
		default:
			if out.Outcome == OutcomeCodeChanged {
				continue
			}
			require.Equal(t, OutcomeCompleted, out.Outcome, label)
			require.NotNil(t, out.Met, label)
			assert.Less(t, *out.Met, len(saved), "%s: a journal row with no matching call is found", label)
		}
	}
}

// WFL-058: the client measures a value on its bytes, as Strait does: a result of exactly the inline limit made of
// multi-byte characters stays inline, and one byte more goes to object storage.
func TestStepRun_WFL058_TheClientMeasuresAResultInBytes(t *testing.T) {
	t.Parallel()
	const limit = 262144
	for name, unit := range map[string]string{"two byte characters": "é", "three byte characters": "€"} {
		size := len(unit)
		text := strings.Repeat(unit, (limit-2)/size) // the quotes make up the two bytes of difference
		pad := limit - 2 - len(text)
		exact := `"` + text + strings.Repeat("a", pad) + `"`
		require.Len(t, exact, limit)
		for _, tc := range []struct {
			name    string
			value   string
			uploads int
		}{
			{"WFL-058 exactly the limit of " + name + " is inline", exact, 0},
			{"WFL-058 one byte over the limit of " + name + " is uploaded", exact[:len(exact)-1] + `a"`, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				d := newP530Drive(t, straitScript{})
				d.extra = map[string]jsontext.Value{"limits": jsontext.Value(`{"inline_bytes":262144,"steps":1000,"branches":200}`)}
				out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
					_, err := c.Run("big", func(context.Context, StepInfo) (any, error) { return jsontext.Value(tc.value), nil })
					return "done", err
				})
				require.Equal(t, OutcomeCompleted, out.Outcome)
				_, _, uploads, _ := d.fake.snapshot()
				assert.Equal(t, tc.uploads, uploads)
				rows := d.fake.journalRows()
				require.Len(t, rows, 1)
				assert.Equal(t, tc.uploads == 1, rows[0].ResultRef != nil, "a reference only above the limit")
			})
		}
	}
}

// WFL-078: an event key built from the run's own input is resolved in the client, before the call to Strait, and
// the saved wait holds the resolved text.
func TestWaitForEvent_WFL078_AKeyBuiltFromTheInputIsResolvedBeforeTheSave(t *testing.T) {
	t.Parallel()
	d := newP530Drive(t, straitScript{})
	d.extra = map[string]jsontext.Value{"input": jsontext.Value(`{"order_id":"ord_42"}`)}
	out := d.call(func(c *Context, in jsontext.Value) (any, error) {
		var input struct {
			OrderID string `json:"order_id"`
		}
		if err := json.Unmarshal(in, &input); err != nil {
			return nil, err
		}
		payload, _, err := c.WaitForEvent("shipped", "order.shipped:"+input.OrderID, nil, time.Hour)
		return payload, err
	})
	require.Equal(t, OutcomeWaiting, out.Outcome)
	_, saves, _, _ := d.fake.snapshot()
	require.Len(t, saves, 1)
	var request SaveRequest
	require.NoError(t, decode(saves[0], &request))
	require.Len(t, request.Steps, 1)
	require.NotNil(t, request.Steps[0].Wait)
	assert.Equal(t, "order.shipped:ord_42", request.Steps[0].Wait.Event, "the key is the resolved text, not a template")
}
