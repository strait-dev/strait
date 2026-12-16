package workflows

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/store"
)

func waitSave(steps ...StepWrite) *SaveRequest {
	for i := range steps {
		steps[i].State = StepWaiting
	}
	return &SaveRequest{Steps: steps}
}

func waitStep(name string, kind domain.StepType, wait string) StepWrite {
	return StepWrite{Name: name, Type: string(kind), Wait: json.RawMessage(wait)}
}

func refusedCode(t *testing.T, err *ProtocolError) string {
	t.Helper()
	if err == nil {
		return ""
	}
	return err.Code
}

// WFL-062, WFL-063: a sleep of any length up to the cap is a saved wake, zero included.
func TestSleep_WFL062_WFL063_ShortAndZeroSleepsAreSavedWakes(t *testing.T) {
	t.Parallel()
	for _, ms := range []string{"0", "5000"} {
		spec, err := parseWait(domain.StepTypeSleep, json.RawMessage(`{"ms":`+ms+`}`), "wait")
		require.Nil(t, err, ms)
		assert.Equal(t, store.WorkflowWaitSleep, spec.Kind)
		assert.False(t, spec.TooLong)
	}
}

// WFL-064: 30 days is taken, one millisecond more is saved as a failed step the code can catch, not refused.
func TestSleep_WFL064_TheCapIsThirtyDaysAndAboveFailsTheStep(t *testing.T) {
	t.Parallel()
	limit := MaxWait.Milliseconds()
	spec, err := parseWait(domain.StepTypeSleep, json.RawMessage(`{"ms":`+jsonInt(limit)+`}`), "wait")
	require.Nil(t, err)
	assert.Equal(t, MaxWait, spec.Sleep)
	assert.False(t, spec.TooLong)

	spec, err = parseWait(domain.StepTypeSleep, json.RawMessage(`{"ms":`+jsonInt(limit+1)+`}`), "wait")
	require.Nil(t, err)
	assert.True(t, spec.TooLong)

	_, err = parseWait(domain.StepTypeSleep, json.RawMessage(`{"ms":-1}`), "wait")
	assert.Equal(t, CodeBadRequest, refusedCode(t, err))
}

// WFL-065, WFL-066: sleep_until keeps the instant the client sent, in UTC, past or future. The store decides
// by the database clock whether it is already due.
func TestSleep_WFL065_WFL066_SleepUntilKeepsTheAbsoluteInstant(t *testing.T) {
	t.Parallel()
	for _, until := range []string{"2030-01-02T03:04:05+02:00", "2001-01-01T00:00:00Z"} {
		spec, err := parseWait(domain.StepTypeSleepUntil, json.RawMessage(`{"until":"`+until+`"}`), "wait")
		require.Nil(t, err, until)
		want, perr := time.Parse(time.RFC3339, until)
		require.NoError(t, perr)
		require.NotNil(t, spec.Until)
		assert.True(t, spec.Until.Equal(want))
		assert.Equal(t, time.UTC, spec.Until.Location())
	}
}

func TestSleep_ASleepHasOnlyItsTime(t *testing.T) {
	t.Parallel()
	for _, wait := range []string{`{"ms":1,"timeout_ms":5}`, `{"ms":1,"until":"2030-01-01T00:00:00Z"}`, `{}`} {
		_, err := parseWait(domain.StepTypeSleep, json.RawMessage(wait), "wait")
		assert.Equal(t, CodeBadRequest, refusedCode(t, err), wait)
	}
	_, err := parseWait(domain.StepTypeSleepUntil, json.RawMessage(`{"ms":1}`), "wait")
	assert.Equal(t, CodeBadRequest, refusedCode(t, err))
}

// WFL-076, WFL-077: an empty key, a key over 512 characters and a key with a control character are refused
// before a wait opens.
func TestWaitForEvent_WFL076_WFL077_EventKeyLimits(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		key  string
		code string
	}{
		"512":     {key: strings.Repeat("k", MaxEventKeyRunes)},
		"512 é":   {key: strings.Repeat("é", MaxEventKeyRunes)},
		"513":     {key: strings.Repeat("k", MaxEventKeyRunes+1), code: CodeBadRequest},
		"control": {key: "order\n1", code: CodeBadRequest},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw, err := json.Marshal(map[string]string{"event": tc.key})
			require.NoError(t, err)
			_, perr := parseWait(domain.StepTypeWaitForEvent, raw, "wait")
			assert.Equal(t, tc.code, refusedCode(t, perr))
		})
	}
	_, perr := parseWait(domain.StepTypeWaitForEvent, json.RawMessage(`{"event":""}`), "wait")
	assert.Equal(t, CodeBadRequest, refusedCode(t, perr), "an empty key")
}

// WFL-075, WFL-080: the timeout is 1 ms to 30 days, and a filter is an object of eq, ne and has that a payload
// that does not match fails.
func TestWaitForEvent_WFL075_WFL080_TimeoutAndFilter(t *testing.T) {
	t.Parallel()
	spec, err := parseWait(domain.StepTypeWaitForEvent,
		json.RawMessage(`{"event":"order.paid","timeout_ms":60000,"filter":{"eq":[["order","a"]]}}`), "wait")
	require.Nil(t, err)
	assert.Equal(t, store.WorkflowWaitEvent, spec.Kind)
	assert.Equal(t, "order.paid", spec.EventKey)
	assert.Equal(t, time.Minute, spec.Timeout)
	fits := fitsWith(eventfilter.Eval)
	assert.True(t, fits(spec.Filter, json.RawMessage(`{"order":"a"}`)))
	assert.False(t, fits(spec.Filter, json.RawMessage(`{"order":"b"}`)), "a filter miss keeps the run waiting")
	assert.True(t, fits(nil, json.RawMessage(`{}`)), "a wait without a filter takes any event")
	assert.False(t, fitsWith(nil)(spec.Filter, json.RawMessage(`{"order":"a"}`)), "no evaluator fits no filter")

	bad := store.WorkflowWaitOpening{Steps: []store.WorkflowWaitStep{{Waits: []store.WorkflowWaitSpec{
		{Kind: store.WorkflowWaitEvent, EventKey: "k", Filter: json.RawMessage(`{"nope":{}}`)},
	}}}}
	assert.Equal(t, CodeBadRequest, refusedCode(t, checkFilters(eventfilter.Eval, &bad)))
	good := store.WorkflowWaitOpening{Steps: []store.WorkflowWaitStep{{Waits: []store.WorkflowWaitSpec{spec}}}}
	assert.Nil(t, checkFilters(eventfilter.Eval, &good))
	assert.Equal(t, CodeBadRequest, refusedCode(t, checkFilters(nil, &good)), "a server without an evaluator refuses filters")

	for _, wait := range []string{
		`{"event":"k","timeout_ms":0}`,
		`{"event":"k","timeout_ms":` + jsonInt(MaxWait.Milliseconds()+1) + `}`,
		`{"event":"k","filter":[1]}`,
		`{"event":"k","input":{}}`,
	} {
		_, err := parseWait(domain.StepTypeWaitForEvent, json.RawMessage(wait), "wait")
		assert.Equal(t, CodeBadRequest, refusedCode(t, err), wait)
	}
}

// WFL-088, WFL-090, WFL-089: an invoke names a job or a workflow; a pipeline is refused as a step this server does
// not take yet, so the code sees a typed refusal and no child starts.
func TestInvoke_WFL088_WFL089_WFL090_Targets(t *testing.T) {
	t.Parallel()
	spec, err := parseWait(domain.StepTypeInvoke,
		json.RawMessage(`{"invoke":{"kind":"job","slug":"send-mail","version":"3"},"input":{"to":"a"},"timeout_ms":1000}`), "wait")
	require.Nil(t, err)
	require.NotNil(t, spec.Invoke)
	assert.Equal(t, store.WorkflowWaitInvoke, spec.Kind)
	assert.Equal(t, store.WorkflowInvokeTarget{
		Kind: store.InvokeJob, Slug: "send-mail", Version: "3", Input: json.RawMessage(`{"to":"a"}`), TimeoutMs: 1000,
		InputField: "wait.input",
	}, *spec.Invoke)

	spec, err = parseWait(domain.StepTypeInvoke, json.RawMessage(`{"invoke":{"kind":"workflow","slug":"w"}}`), "wait")
	require.Nil(t, err)
	assert.Equal(t, store.InvokeWorkflow, spec.Invoke.Kind)

	_, err = parseWait(domain.StepTypeInvoke, json.RawMessage(`{"invoke":{"kind":"pipeline","slug":"p"}}`), "wait")
	assert.Equal(t, CodeUnsupportedStepType, refusedCode(t, err))
}

func TestInvoke_BadTargetsAreRefused(t *testing.T) {
	t.Parallel()
	big := `"` + strings.Repeat("x", MaxInlineResult) + `"`
	cases := map[string]struct {
		wait string
		code string
	}{
		"kind":      {wait: `{"invoke":{"kind":"script","slug":"s"}}`, code: CodeBadRequest},
		"no slug":   {wait: `{"invoke":{"kind":"job","slug":""}}`, code: CodeBadRequest},
		"long slug": {wait: `{"invoke":{"kind":"job","slug":"` + strings.Repeat("s", maxSlugRunes+1) + `"}}`, code: CodeBadRequest},
		"filter":    {wait: `{"invoke":{"kind":"job","slug":"s"},"filter":{}}`, code: CodeBadRequest},
		"input_ref": {wait: `{"invoke":{"kind":"job","slug":"s"},"input_ref":{"id":"v"}}`, code: CodeBadRequest},
		"too large": {wait: `{"invoke":{"kind":"job","slug":"s"},"input":` + big + `}`, code: CodeTooLarge},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := parseWait(domain.StepTypeInvoke, json.RawMessage(tc.wait), "wait")
			assert.Equal(t, tc.code, refusedCode(t, err))
		})
	}
}

// WFL-006: the input of an invoke over the inline limit travels as a reference the client uploaded. The shape is
// checked here; whether the run may use the value is for the opening, which takes it.
func TestInvoke_WFL006_InputRefShape(t *testing.T) {
	t.Parallel()
	sum := strings.Repeat("ab", 32)
	ref := func(size int64) string {
		return `{"key":"values/p/v","size":` + strconv.FormatInt(size, 10) + `,"sha256":"` + sum + `"}`
	}
	t.Run("WFL-006 a reference is the input of the child", func(t *testing.T) {
		t.Parallel()
		spec, err := parseWait(domain.StepTypeInvoke,
			json.RawMessage(`{"invoke":{"kind":"workflow","slug":"w"},"input_ref":`+ref(300_000)+`}`), "wait")
		require.Nil(t, err)
		require.NotNil(t, spec.Invoke.InputRef)
		assert.Equal(t, domain.ValueRef{Key: "values/p/v", Size: 300_000, SHA256: sum}, *spec.Invoke.InputRef)
		assert.Nil(t, spec.Invoke.Input)
	})
	cases := map[string]struct {
		wait string
		code string
	}{
		"WFL-006 an input and its reference":    {wait: `{"invoke":{"kind":"job","slug":"s"},"input":1,"input_ref":` + ref(10) + `}`, code: CodeBadRequest},
		"WFL-006 a value over 10 MiB":           {wait: `{"invoke":{"kind":"job","slug":"s"},"input_ref":` + ref(domain.MaxValueSize+1) + `}`, code: CodeTooLarge},
		"WFL-006 a reference without a hash":    {wait: `{"invoke":{"kind":"job","slug":"s"},"input_ref":{"key":"k","size":1}}`, code: CodeBadRequest},
		"WFL-006 a reference of an empty value": {wait: `{"invoke":{"kind":"job","slug":"s"},"input_ref":` + ref(0) + `}`, code: CodeBadRequest},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := parseWait(domain.StepTypeInvoke, json.RawMessage(tc.wait), "wait")
			assert.Equal(t, tc.code, refusedCode(t, err))
		})
	}
}

// A select keeps its branches in the order the client wrote them: the first branch met decides.
func TestSelect_BranchesKeepTheirOrder(t *testing.T) {
	t.Parallel()
	step := StepWrite{
		Name: "first", Type: string(domain.StepTypeSelect), State: StepWaiting,
		Branches: json.RawMessage(`{"timer":{"ms":1000},"paid":{"event":"order.paid"},"child":{"invoke":{"kind":"job","slug":"j"}}}`),
	}
	require.Nil(t, checkWaitSave(&SaveRequest{Steps: []StepWrite{step}}))
	waits, err := waitsOf(&step)
	require.Nil(t, err)
	require.Len(t, waits, 3)
	assert.Equal(t, []string{"timer", "paid", "child"}, []string{waits[0].Label, waits[1].Label, waits[2].Label})
	assert.Equal(t, []string{store.WorkflowWaitSleep, store.WorkflowWaitEvent, store.WorkflowWaitInvoke},
		[]string{waits[0].Kind, waits[1].Kind, waits[2].Kind})
}

func TestSelect_BadBranchesAreRefused(t *testing.T) {
	t.Parallel()
	for _, branches := range []string{`{}`, `[]`, `{"a":{"ms":1},"a":{"ms":2}}`, `{"a":{"ms":1,"event":"k"}}`, `{"":{"ms":1}}`} {
		step := StepWrite{Name: "s", Type: string(domain.StepTypeSelect), State: StepWaiting, Branches: json.RawMessage(branches)}
		assert.Equal(t, CodeBadRequest, refusedCode(t, checkWaitSave(&SaveRequest{Steps: []StepWrite{step}})), branches)
	}
}

func TestWaitSave_IsOnlyWaits(t *testing.T) {
	t.Parallel()
	ok := waitSave(waitStep("a", domain.StepTypeSleep, `{"ms":1}`), waitStep("b", domain.StepTypeWaitForEvent, `{"event":"k"}`))
	assert.True(t, isWaitSave(ok))
	assert.Nil(t, checkWaitSave(ok))

	mixed := waitSave(waitStep("a", domain.StepTypeSleep, `{"ms":1}`))
	mixed.Steps = append(mixed.Steps, StepWrite{Name: "b", Type: string(domain.StepTypeRun), State: "completed"})
	assert.Equal(t, CodeBadRequest, refusedCode(t, checkWaitSave(mixed)))

	twice := waitSave(waitStep("a", domain.StepTypeSleep, `{"ms":1}`), waitStep("a", domain.StepTypeSleep, `{"ms":2}`))
	assert.Equal(t, CodeBadRequest, refusedCode(t, checkWaitSave(twice)))

	withResult := waitSave(waitStep("a", domain.StepTypeSleep, `{"ms":1}`))
	withResult.Steps[0].Result = json.RawMessage(`1`)
	assert.Equal(t, CodeBadRequest, refusedCode(t, checkWaitSave(withResult)))

	notAWait := waitSave(StepWrite{Name: "a", Type: string(domain.StepTypeRun)})
	assert.Equal(t, CodeBadRequest, refusedCode(t, checkWaitSave(notAWait)))

	unknown := waitSave(StepWrite{Name: "a", Type: "teleport"})
	assert.Equal(t, CodeUnsupportedStepType, refusedCode(t, checkWaitSave(unknown)))
}

// WFL-067: the opening carries the step key and the parsed waits; the wake time is computed once, by the store,
// and a repeated save reads the saved row back.
func TestWaitSave_WFL067_OpeningCarriesTheCallerAndTheKeys(t *testing.T) {
	t.Parallel()
	met := 2
	req := waitSave(waitStep("nap", domain.StepTypeSleep, `{"ms":60000}`))
	req.Steps[0].Branch, req.Steps[0].Counter = "b", 1
	req.Met = &met
	caller := Caller{RunID: "run", ProjectID: "p", EnvironmentID: "e", Attempt: 2, Claim: 7}
	open, err := openingOf(caller, req)
	require.NoError(t, err)
	assert.Equal(t, "run", open.RunID)
	assert.Equal(t, int64(7), open.Claim)
	assert.Equal(t, 2, open.Met)
	assert.Equal(t, DefaultMaxSteps, open.MaxSteps)
	require.Len(t, open.Steps, 1)
	assert.Equal(t, domain.StepKey("b", "nap", 1), open.Steps[0].Key)
	require.Len(t, open.Steps[0].Waits, 1)
	assert.Equal(t, time.Minute, open.Steps[0].Waits[0].Sleep)
}

func jsonInt(n int64) string {
	raw, err := json.Marshal(n)
	if err != nil {
		panic(err)
	}
	return string(raw)
}
