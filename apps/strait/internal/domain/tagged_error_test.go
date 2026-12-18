package domain

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sampleTaggedErrors holds one filled value of every tagged error.
func sampleTaggedErrors() []TaggedError {
	return []TaggedError{
		&InvalidIDError{Reason: IDWrongPrefix, Expected: IDPrefixRun},
		&UnknownValueError{Subject: "run_state"},
		&InvalidTransitionError{Subject: "run", From: "completed", To: "queued"},
		&InvalidFailureReasonError{
			Subject: "run", State: "failed", Reason: FailureReasonCodeChanged, Problem: FailureReasonNotAllowed,
		},
		&HeldActionRunStateError{RunState: RunStateRunning},
		&RunDefinitionError{Kind: RunKindExternal, Missing: false},
		&InvalidTagError{Problem: TagEmptyKey, Index: 0},
		&TriggerWindowError{Field: "batch_window_secs", Secs: MaxTriggerWindowSecs + 1},
		&PayloadTooLargeError{Size: MaxValueSize + 1, Limit: MaxValueSize},
		&InvalidAmountError{Problem: AmountNegative},
		&InvalidMetadataError{Problem: MetadataTooDeep},
		&RunNotFoundError{RunID: "run_" + vectorSuffix},
		&UndecodableError{Problem: UndecodableUnknownTag},
		&WorkflowFieldError{Field: "workflows[0].slug", Reason: "must be lowercase"},
		&StepGraphError{Step: 1, Field: "depends_on", Reason: "makes a circle of steps", Circle: []int{1, 2}, Message: "cycle detected"},
	}
}

func TestDOM087_JSONRoundTrip(t *testing.T) {
	t.Parallel()
	samples := sampleTaggedErrors()
	require.Len(t, samples, len(taggedErrors), "every registered error needs a sample")

	for _, original := range samples {
		t.Run("DOM-087 "+original.ErrorTag(), func(t *testing.T) {
			t.Parallel()
			encoded, err := json.Marshal(original)
			require.NoError(t, err)

			var head map[string]any
			require.NoError(t, json.Unmarshal(encoded, &head))
			assert.Equal(t, original.ErrorTag(), head["_tag"])

			decoded, err := DecodeError(encoded)
			require.NoError(t, err)
			assert.Empty(t, cmp.Diff(original, decoded))
			assert.Equal(t, original.Error(), decoded.Error())
			assert.Equal(t, original.ErrorKind(), decoded.ErrorKind())

			// json.Unmarshal into the concrete type works too, and errors.As
			// finds it through wrapping.
			concrete := reflect.New(reflect.TypeOf(original).Elem()).Interface()
			require.NoError(t, json.Unmarshal(encoded, concrete))
			assert.Empty(t, cmp.Diff(original, concrete))

			target := reflect.New(reflect.TypeOf(original))
			require.ErrorAs(t, fmt.Errorf("outer: %w", decoded), target.Interface())
		})
	}

	t.Run("DOM-087 RunNotFound keeps its id after the trip", func(t *testing.T) {
		t.Parallel()
		original := NewRunNotFoundErrorForID(uuid.MustParse(vectorUUID))
		encoded, err := json.Marshal(original)
		require.NoError(t, err)
		assert.JSONEq(t, `{"_tag":"RunNotFound","run_id":"run_`+vectorSuffix+`"}`, string(encoded))

		decoded, err := DecodeError(encoded)
		require.NoError(t, err)
		var notFound *RunNotFoundError
		require.ErrorAs(t, fmt.Errorf("get run: %w", decoded), &notFound)
		assert.Equal(t, original, notFound)
	})
}

func TestDOM088_UndecodableBodies(t *testing.T) {
	t.Parallel()
	const marker = "do-not-echo-this"
	cases := map[string]UndecodableProblem{
		`{"_tag":"` + marker + `"}`:            UndecodableUnknownTag,
		`{"run_id":"` + marker + `"}`:          UndecodableUnknownTag,
		`{}`:                                   UndecodableUnknownTag,
		`null`:                                 UndecodableUnknownTag,
		`{"_tag":"RunNotFound"}`:               UndecodableMissingField,
		`{"_tag":"RunNotFound","run_id":null}`: UndecodableMissingField,
		`{"_tag":"InvalidTransition","from":"` + marker + `"}`:   UndecodableMissingField,
		`{"_tag":"RunNotFound","run_id":{"x":"` + marker + `"}}`: UndecodableMalformed,
		`{"_tag":7}`:       UndecodableMalformed,
		`[` + marker:       UndecodableMalformed,
		``:                 UndecodableMalformed,
		`"` + marker + `"`: UndecodableMalformed,
	}
	for input, problem := range cases {
		decoded, err := DecodeError([]byte(input))
		assert.Nil(t, decoded, input)
		var undecodable *UndecodableError
		require.ErrorAs(t, err, &undecodable, input)
		assert.Equal(t, problem, undecodable.Problem, input)
		assert.NotContains(t, err.Error(), marker)
	}

	var wrongType RunNotFoundError
	err := json.Unmarshal([]byte(`{"_tag":"InvalidTag","problem":"empty_key","index":0}`), &wrongType)
	var undecodable *UndecodableError
	require.ErrorAs(t, err, &undecodable)
	assert.Equal(t, UndecodableUnknownTag, undecodable.Problem)
}

func TestDOM092_ErrorsNeverCarrySecrets(t *testing.T) {
	t.Parallel()
	const secret = "sk_live_9d41e0b7c2"
	sealed := NewSealedValue([]byte(secret))
	shown := sealed.String()

	collect := map[string]error{}
	_, collect["id"] = ParseID(IDPrefixRun, secret)
	_, collect["id suffix"] = ParseID(IDPrefixRun, "run_"+secret)
	_, _, collect["any id"] = DecodeID(secret)
	collect["run not found"] = NewRunNotFoundError(secret)
	_, collect["state"] = ParseRunState(secret)
	_, collect["move"] = TransitionRun(RunStateName(secret), RunStateQueued, FailureReasonNone)
	_, collect["reason"] = ParseFailureReason(secret)
	collect["reason pair"] = CheckRunFailureReason(RunStateFailed, FailureReason(secret))
	_, collect["tag"] = ParseTag(secret)
	_, collect["tags"] = ParseTags([]string{"a:b", secret})
	collect["metadata"] = CheckRunMetadata([]byte(`{"_` + secret + `":"` + secret + `"}`))
	var amount MicroUSD
	collect["amount"] = json.Unmarshal([]byte(`"`+secret+`"`), &amount)
	var tier RiskTier
	collect["tier"] = tier.Scan(secret)
	collect["sealed field"] = fmt.Errorf("open %v: %w", sealed, &UnknownValueError{Subject: "risk_tier"})

	for name, err := range collect {
		require.Error(t, err, name)
		assert.NotContains(t, err.Error(), secret, name)

		var tagged TaggedError
		require.ErrorAs(t, err, &tagged, name)
		encoded, marshalErr := json.Marshal(tagged)
		require.NoError(t, marshalErr, name)
		assert.NotContains(t, string(encoded), secret, name)
		assert.NotContains(t, string(encoded), "9d41e0b7", name)
	}
	assert.Contains(t, collect["sealed field"].Error(), shown)
}

func TestDOM096_OtherProjectLooksLikeNotFound(t *testing.T) {
	t.Parallel()
	// One run id: first nobody has it, then another project does. The caller
	// builds the error from the id alone in both cases.
	id := NewID()
	missing := NewRunNotFoundErrorForID(id)
	otherProject := NewRunNotFoundErrorForID(id)

	assert.Equal(t, missing, otherProject)
	assert.Equal(t, missing.Error(), otherProject.Error())
	assert.Equal(t, ErrorKindNotFound, missing.ErrorKind())

	// The type has no room for an owner, so none can leak.
	fields := reflect.TypeFor[RunNotFoundError]()
	require.Equal(t, 1, fields.NumField())
	assert.Equal(t, "RunID", fields.Field(0).Name)
}

func TestDOM099_WrongPrefixInsideAnError(t *testing.T) {
	t.Parallel()
	valid := "run_" + vectorSuffix
	assert.Equal(t, valid, NewRunNotFoundError(valid).RunID)

	for input, label := range map[string]string{
		"act_" + vectorSuffix:            "invalid:wrong_prefix",
		"run_nope":                       "invalid:bad_length",
		strings.Repeat("x", 10_000):      "invalid:missing_prefix",
		"'; DROP TABLE runs; --":         "invalid:missing_prefix",
		"run_" + strings.Repeat("u", 26): "invalid:bad_character",
	} {
		got := NewRunNotFoundError(input)
		assert.Equal(t, label, got.RunID)
		assert.NotContains(t, got.Error(), input)
	}
	assert.Equal(t, "invalid:bad_version",
		NewRunNotFoundErrorForID(uuid.MustParse("f47ac10b-58cc-4372-a567-0e02b2c3d479")).RunID)
}
