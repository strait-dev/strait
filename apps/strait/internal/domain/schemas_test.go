package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDOM076_RunKinds(t *testing.T) {
	t.Parallel()
	want := []RunKind{"job", "workflow", "pipeline", "agent", "external"}
	assert.ElementsMatch(t, want, RunKinds())
	for _, kind := range want {
		got, err := ParseRunKind(string(kind))
		require.NoError(t, err)
		assert.Equal(t, kind, got)
	}
	for _, raw := range []string{"", "JOB", "task", "workflow_run"} {
		_, err := ParseRunKind(raw)
		requireUnknownValue(t, err, "run_kind")
	}
}

func TestDOM077_RunKindAndDefinition(t *testing.T) {
	t.Parallel()
	defined := uuid.NullUUID{UUID: NewID(), Valid: true}
	none := uuid.NullUUID{}

	requireMissing := func(t *testing.T, err error, missing bool) {
		t.Helper()
		var invalid *RunDefinitionError
		require.ErrorAs(t, err, &invalid)
		assert.Equal(t, missing, invalid.Missing)
	}

	require.NoError(t, CheckRunDefinition(RunKindExternal, none))
	requireMissing(t, CheckRunDefinition(RunKindExternal, defined), false)

	for _, kind := range []RunKind{RunKindJob, RunKindWorkflow, RunKindPipeline, RunKindAgent} {
		require.NoError(t, CheckRunDefinition(kind, defined))
		requireMissing(t, CheckRunDefinition(kind, none), true)
		requireMissing(t, CheckRunDefinition(kind, uuid.NullUUID{Valid: true}), true)
	}
	requireUnknownValue(t, CheckRunDefinition("task", defined), "run_kind")
}

func TestDOM079_RiskTiers(t *testing.T) {
	t.Parallel()
	for _, tier := range []RiskTier{RiskTierRead, RiskTierWrite, RiskTierCritical} {
		raw := string(tier)
		got, err := ParseRiskTier(&raw)
		require.NoError(t, err)
		assert.Equal(t, tier, got)
		assert.True(t, got.Classified())

		encoded, err := json.Marshal(tier)
		require.NoError(t, err)
		assert.JSONEq(t, fmt.Sprintf("%q", raw), string(encoded))
	}

	unclassified, err := ParseRiskTier(nil)
	require.NoError(t, err)
	assert.Equal(t, RiskTierUnclassified, unclassified)
	assert.NotEqual(t, RiskTierRead, unclassified)
	assert.False(t, unclassified.Classified())
	assert.Equal(t, "unclassified", unclassified.String())

	var zero RiskTier
	assert.Equal(t, RiskTierUnclassified, zero, "a tier nobody set is unclassified")

	encoded, err := json.Marshal(unclassified)
	require.NoError(t, err)
	assert.Equal(t, "null", string(encoded))
	decoded := RiskTierRead
	require.NoError(t, json.Unmarshal([]byte("null"), &decoded))
	assert.Equal(t, RiskTierUnclassified, decoded)

	value, err := unclassified.Value()
	require.NoError(t, err)
	assert.Nil(t, value)
	scanned := RiskTierRead
	require.NoError(t, scanned.Scan(nil))
	assert.Equal(t, RiskTierUnclassified, scanned)

	for _, raw := range []string{"", "unclassified", "READ", "admin"} {
		_, err := ParseRiskTier(&raw)
		requireUnknownValue(t, err, "risk_tier")
		requireUnknownValue(t, scanned.Scan(raw), "risk_tier")
		require.Error(t, json.Unmarshal([]byte(fmt.Sprintf("%q", raw)), &decoded))
	}
}

func TestDOM080_Tags(t *testing.T) {
	t.Parallel()
	requireTagProblem := func(t *testing.T, err error, problem TagProblem, index int) {
		t.Helper()
		var invalid *InvalidTagError
		require.ErrorAs(t, err, &invalid)
		assert.Equal(t, problem, invalid.Problem)
		assert.Equal(t, index, invalid.Index)
	}

	for raw, want := range map[string]Tag{
		"env:prod": {Key: "env", Value: "prod"},
		"a:b:c":    {Key: "a", Value: "b:c"},
		"k:":       {Key: "k", Value: ""},
	} {
		got, err := ParseTag(raw)
		require.NoError(t, err)
		assert.Equal(t, want, got)
		assert.Equal(t, raw, got.String())
	}

	for raw, problem := range map[string]TagProblem{
		"nokey":                          TagNoSeparator,
		"":                               TagNoSeparator,
		":v":                             TagEmptyKey,
		strings.Repeat("k", 129) + ":v":  TagKeyTooLong,
		"k:" + strings.Repeat("v", 129):  TagValueTooLong,
		"k:\x00":                         TagBadEncoding,
		"k:\xff":                         TagBadEncoding,
		strings.Repeat("é", 65) + ":v":   TagKeyTooLong,
		"k:" + strings.Repeat("é", 64+1): TagValueTooLong,
	} {
		_, err := ParseTag(raw)
		requireTagProblem(t, err, problem, -1)
	}

	_, err := ParseTag(strings.Repeat("k", 128) + ":" + strings.Repeat("v", 128))
	require.NoError(t, err)

	list := make([]string, MaxTags)
	for i := range list {
		list[i] = fmt.Sprintf("k%d:v", i)
	}
	tags, err := ParseTags(list)
	require.NoError(t, err)
	assert.Len(t, tags, 32)

	_, err = ParseTags(slices.Concat(list, []string{"one:more"}))
	requireTagProblem(t, err, TagTooMany, -1)
	_, err = ParseTags([]string{"a:b", "nokey"})
	requireTagProblem(t, err, TagNoSeparator, 1)
}

func TestDOM081_InlineOrReference(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 262_144, InlineValueLimit)

	atLimit := bytes.Repeat([]byte("a"), 262_144)
	inline, err := PlaceValue(atLimit, "values/one")
	require.NoError(t, err)
	assert.Nil(t, inline.Ref)
	assert.Equal(t, atLimit, inline.Inline)
	atLimit[0] = 'z'
	assert.Equal(t, byte('a'), inline.Inline[0], "the stored value is a copy")

	over := bytes.Repeat([]byte("a"), 262_145)
	referenced, err := PlaceValue(over, "values/two")
	require.NoError(t, err)
	assert.Nil(t, referenced.Inline)
	require.NotNil(t, referenced.Ref)
	sum := sha256.Sum256(over)
	assert.Equal(t, ValueRef{Key: "values/two", Size: 262_145, SHA256: hex.EncodeToString(sum[:])}, *referenced.Ref)
}

func TestDOM082_HardSizeCap(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 10_485_760, MaxValueSize)

	atCap, err := PlaceValue(make([]byte, MaxValueSize), "values/big")
	require.NoError(t, err)
	require.NotNil(t, atCap.Ref)

	secret := bytes.Repeat([]byte("s3cret"), MaxValueSize/6+1)[:MaxValueSize+1]
	_, err = PlaceValue(secret, "values/too-big")
	var tooLarge *PayloadTooLargeError
	require.ErrorAs(t, err, &tooLarge)
	assert.Equal(t, int64(MaxValueSize+1), tooLarge.Size)
	assert.Equal(t, int64(MaxValueSize), tooLarge.Limit)
	encoded, err := json.Marshal(tooLarge)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded)+tooLarge.Error(), "s3cret")
	assert.NotContains(t, string(encoded)+tooLarge.Error(), "values/too-big")
}

func TestDOM083_MicroUSD(t *testing.T) {
	t.Parallel()
	requireAmountProblem := func(t *testing.T, err error, problem AmountProblem) {
		t.Helper()
		var invalid *InvalidAmountError
		require.ErrorAs(t, err, &invalid)
		assert.Equal(t, problem, invalid.Problem)
	}

	for _, ok := range []float64{0, 1, 1_000_000, float64(1<<53 - 1)} {
		got, err := MicroUSDFromFloat(ok)
		require.NoError(t, err)
		assert.Equal(t, MicroUSD(ok), got)
		require.NoError(t, got.Check())
	}
	for value, problem := range map[float64]AmountProblem{
		1.5:          AmountNotWhole,
		-1:           AmountNegative,
		1 << 53:      AmountTooLarge,
		math.Inf(1):  AmountTooLarge,
		math.Inf(-1): AmountNegative,
	} {
		_, err := MicroUSDFromFloat(value)
		requireAmountProblem(t, err, problem)
	}
	_, err := MicroUSDFromFloat(math.NaN())
	requireAmountProblem(t, err, AmountNotWhole)

	var amount MicroUSD
	require.NoError(t, json.Unmarshal([]byte("9007199254740991"), &amount))
	assert.Equal(t, MaxMicroUSD, amount)
	for raw, problem := range map[string]AmountProblem{
		"1.5":              AmountNotWhole,
		"1e3":              AmountNotWhole,
		`"5"`:              AmountNotWhole,
		"-1":               AmountNegative,
		"9007199254740992": AmountTooLarge,
	} {
		requireAmountProblem(t, json.Unmarshal([]byte(raw), &amount), problem)
	}
	assert.Equal(t, MaxMicroUSD, amount, "a refused amount leaves the target unchanged")
}

func TestDOM084_RunMetadata(t *testing.T) {
	t.Parallel()
	requireMetadataProblem := func(t *testing.T, err error, problem MetadataProblem) {
		t.Helper()
		var invalid *InvalidMetadataError
		require.ErrorAs(t, err, &invalid)
		assert.Equal(t, problem, invalid.Problem)
	}
	sized := func(total int) []byte {
		const frame = `{"k":""}`
		return []byte(`{"k":"` + strings.Repeat("a", total-len(frame)) + `"}`)
	}

	for _, ok := range []string{
		`{}`,
		`{"team":"billing","count":3,"nested":{"_inner":true}}`,
		`{"a":{"b":{"c":{}}}}`,
		`{"a":[[[1]]]}`,
	} {
		require.NoError(t, CheckRunMetadata([]byte(ok)), ok)
	}
	require.NoError(t, CheckRunMetadata(sized(16_384)))

	requireMetadataProblem(t, CheckRunMetadata(sized(16_385)), MetadataTooLarge)
	requireMetadataProblem(t, CheckRunMetadata(sized(1<<20)), MetadataTooLarge)
	requireMetadataProblem(t, CheckRunMetadata([]byte(`{"a":{"b":{"c":{"d":{}}}}}`)), MetadataTooDeep)
	requireMetadataProblem(t, CheckRunMetadata([]byte(`{"a":[[[[1]]]]}`)), MetadataTooDeep)

	for _, reserved := range []string{`{"_trace_parent":"x"}`, `{"ok":1,"_sentry_trace":"y"}`, `{"_":1}`} {
		requireMetadataProblem(t, CheckRunMetadata([]byte(reserved)), MetadataReservedKey)
	}
	for _, other := range []string{``, `null`, `[]`, `"text"`, `7`, `{`, `{} {}`} {
		requireMetadataProblem(t, CheckRunMetadata([]byte(other)), MetadataNotObject)
	}
}

func TestDOM085_SealedValueNeverPrints(t *testing.T) {
	t.Parallel()
	const plain = "sk-live-4f9a2c71"
	sealed := NewSealedValue([]byte(plain))

	type exported struct{ Key SealedValue }
	type unexported struct{ key SealedValue }
	type unexportedList struct {
		keys  []SealedValue
		clear []SecretValue
	}

	text, err := sealed.MarshalText()
	require.NoError(t, err)
	asJSON, err := json.Marshal(sealed)
	require.NoError(t, err)
	nested, err := json.Marshal(map[string]any{"value": exported{Key: sealed}, "pointer": &sealed})
	require.NoError(t, err)

	var logged bytes.Buffer
	for _, handler := range []slog.Handler{
		slog.NewTextHandler(&logged, nil),
		slog.NewJSONHandler(&logged, nil),
	} {
		slog.New(handler).Info("seal", "direct", sealed, "pointer", &sealed, "struct", exported{Key: sealed})
	}

	verbs := []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d"}
	outputs := make([]string, 0, 5+6*len(verbs))
	outputs = append(outputs, sealed.String(), string(text), string(asJSON), string(nested), logged.String())
	for _, verb := range verbs {
		outputs = append(outputs,
			fmt.Sprintf(verb, sealed),
			fmt.Sprintf(verb, &sealed),
			fmt.Sprintf(verb, exported{Key: sealed}),
			fmt.Sprintf(verb, unexported{key: sealed}),
			fmt.Sprintf(verb, []SealedValue{sealed}),
			fmt.Sprintf(verb, unexportedList{
				keys:  []SealedValue{sealed},
				clear: []SecretValue{NewSecretValue([]byte(plain))},
			}),
		)
	}

	for _, output := range outputs {
		assert.NotContains(t, output, plain)
		assert.NotContains(t, output, hex.EncodeToString([]byte(plain)))
		assert.NotContains(t, output, "115 107 45") // the bytes of "sk-" in decimal
	}
	assert.Equal(t, "[sealed]", sealed.String())
	assert.JSONEq(t, `"[sealed]"`, string(asJSON))
	assert.Contains(t, logged.String(), "[sealed]")

	var decoded SealedValue
	err = json.Unmarshal(asJSON, &decoded) //nolint:staticcheck // the missing decoder is the behavior under test
	require.Error(t, err, "a placeholder is never read back as a secret")

	revealed := sealed.Reveal()
	assert.Equal(t, plain, string(revealed))
	revealed[0] = 'X'
	assert.Equal(t, plain, string(sealed.Reveal()))
	assert.Nil(t, SealedValue{}.Reveal())
}
