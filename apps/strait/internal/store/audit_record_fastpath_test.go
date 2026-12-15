package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// referenceRedact is RedactSecretShapes with every pattern run on every string:
// what the guards must not change.
func referenceRedact(value any, found map[string]struct{}) (any, bool) {
	switch v := value.(type) {
	case string:
		out := v
		for _, shape := range recordSecretShapes {
			if shape.Pattern.MatchString(out) {
				found[shape.Name] = struct{}{}
				out = shape.Pattern.ReplaceAllString(out, "[redacted:"+shape.Name+"]")
			}
		}
		return out, out != v
	case map[string]any:
		keys := slices.Sorted(maps.Keys(v))
		redactedKeys := make(map[string]string, len(keys))
		reserved := make(map[string]struct{}, len(keys))
		keyChanged := false
		for _, key := range keys {
			out := key
			for _, shape := range recordSecretShapes {
				if shape.Pattern.MatchString(out) {
					found[shape.Name] = struct{}{}
					out = shape.Pattern.ReplaceAllString(out, "[redacted:"+shape.Name+"]")
				}
			}
			redactedKeys[key] = out
			if out != key {
				keyChanged = true
			} else {
				reserved[key] = struct{}{}
			}
		}
		var out map[string]any
		if keyChanged {
			out = make(map[string]any, len(v))
		}
		for _, key := range keys {
			redacted, changed := referenceRedact(v[key], found)
			rk := redactedKeys[key]
			if rk == key && !changed {
				if out != nil {
					out[key] = v[key]
				}
				continue
			}
			if out == nil {
				out = maps.Clone(v)
			}
			if rk == key {
				out[key] = redacted
				continue
			}
			delete(out, key)
			candidate := rk
			for n := 2; ; n++ {
				if _, taken := reserved[candidate]; !taken {
					break
				}
				candidate = fmt.Sprintf("%s#%d", rk, n)
			}
			reserved[candidate] = struct{}{}
			out[candidate] = redacted
		}
		if out == nil {
			return v, false
		}
		return out, true
	case []any:
		var out []any
		for i, child := range v {
			if redacted, changed := referenceRedact(child, found); changed {
				if out == nil {
					out = slices.Clone(v)
				}
				out[i] = redacted
			}
		}
		if out == nil {
			return v, false
		}
		return out, true
	default:
		return v, false
	}
}

// referencePrepareRecordData is PrepareRecordData with no fast path and no guards.
func referencePrepareRecordData(action string, details json.RawMessage, hidden []string, hash func([]byte) string) (RecordData, error) {
	if len(details) == 0 {
		details = json.RawMessage(`{}`)
	}
	decoder := json.NewDecoder(bytes.NewReader(details))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return RecordData{}, fmt.Errorf("record data is not JSON: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return RecordData{}, errors.New("record data is not one JSON value")
	}
	changed := false
	for _, path := range hidden {
		hid, err := hideField(value, strings.Split(path, "."), hash)
		if err != nil {
			return RecordData{}, fmt.Errorf("hide record field %q: %w", path, err)
		}
		changed = changed || hid
	}
	found := map[string]struct{}{}
	redacted, shapesChanged := referenceRedact(value, found)
	var shapes []string
	if shapesChanged {
		shapes = slices.Sorted(maps.Keys(found))
	}
	if len(shapes) > 0 {
		value, changed = redacted, true
		if object, ok := value.(map[string]any); ok {
			object[recordRedactedKey] = shapes
		}
	}
	stored := details
	if changed {
		encoded, err := json.Marshal(value)
		if err != nil {
			return RecordData{}, fmt.Errorf("encode record data: %w", err)
		}
		stored = encoded
	}
	if len(stored) <= RecordDataCapBytes {
		return RecordData{Stored: stored}, nil
	}
	sum := sha256.Sum256(stored)
	fullHash := hex.EncodeToString(sum[:])
	marker := map[string]any{
		"_truncated":     true,
		"original_bytes": len(stored),
		"cap_bytes":      RecordDataCapBytes,
		"full_sha256":    fullHash,
		"action":         action,
	}
	if len(shapes) > 0 {
		marker[recordRedactedKey] = shapes
	}
	encoded, err := json.Marshal(marker)
	if err != nil {
		return RecordData{}, fmt.Errorf("encode record truncation marker: %w", err)
	}
	return RecordData{Stored: encoded, FullHash: fullHash}, nil
}

func requireSamePreparedData(t *testing.T, details string, hidden []string) {
	t.Helper()
	opaque := func([]byte) string { return "h" }
	want, wantErr := referencePrepareRecordData("act", json.RawMessage(details), hidden, opaque)
	got, gotErr := PrepareRecordData("act", json.RawMessage(details), hidden, opaque)
	if wantErr != nil {
		require.Error(t, gotErr, "details %q", details)
		assert.Equal(t, wantErr.Error(), gotErr.Error(), "details %q", details)
		return
	}
	require.NoError(t, gotErr, "details %q", details)
	assert.Equal(t, string(want.Stored), string(got.Stored), "details %q", details)
	assert.Equal(t, want.FullHash, got.FullHash, "details %q", details)
}

var secretShapeSamples = map[string]string{
	"stripe_secret_key":       "sk_live_" + strings.Repeat("a", 16),
	"webhook_signing_secret":  "whsec_" + strings.Repeat("b", 16),
	"github_personal_token":   "ghp_" + strings.Repeat("c", 20),
	"slack_bot_token":         "xoxb-" + strings.Repeat("d", 20),
	"jwt_like":                "eyJhbGciOiJIUzI1NiJ9aaaa." + strings.Repeat("e", 12) + "." + strings.Repeat("f", 12),
	"aws_access_key":          "AKIA" + strings.Repeat("A", 16),
	"google_api_key":          "AIza" + strings.Repeat("g", 35),
	"bearer_token":            "Bearer " + strings.Repeat("h", 20),
	"private_key_block":       "-----BEGIN RSA PRIVATE KEY-----",
	"strait_api_key_raw":      "strait_" + strings.Repeat("a", 40),
	"endpoint_signing_secret": "esec_" + strings.Repeat("a", 64),
}

// Every string a shape's pattern matches passes that shape's guard, so a guard
// can only skip what the pattern would have skipped.
func TestSecretShapeGuardsAdmitWhatEachPatternMatches(t *testing.T) {
	t.Parallel()
	require.Len(t, secretShapeSamples, len(recordSecretShapes))
	for _, shape := range recordSecretShapes {
		sample, ok := secretShapeSamples[shape.Name]
		require.True(t, ok, shape.Name)
		variants := []string{sample, "prefix " + sample + " suffix", `{"note":"` + sample + `"}`}
		if shape.foldCase {
			variants = append(variants, strings.ToUpper(sample), strings.ToLower(sample), "bEaReR "+strings.Repeat("h", 20))
		}
		for _, text := range variants {
			if !shape.Pattern.MatchString(text) {
				continue
			}
			assert.True(t, shape.mayMatch(text), "%s guard rejected %q", shape.Name, text)
			assert.True(t, shape.mayMatchBytes([]byte(text)), "%s byte guard rejected %q", shape.Name, text)
		}
		assert.True(t, shape.Pattern.MatchString(sample), "sample of %s must match its pattern", shape.Name)
	}
}

func TestPrepareRecordDataMatchesTheFullPass(t *testing.T) {
	t.Parallel()
	long := `{"blob":"` + strings.Repeat("x", RecordDataCapBytes) + `"}`
	cases := make([]string, 0, 16+4*len(secretShapeSamples)+2)
	cases = append(cases,
		``, `{}`, `null`, `[]`, `7`, `"text"`,
		`{"run_id":"0198f4c2-7b1e-7c3a-9d21-5a4e8f6b1c30","state":"queued","attempt":1}`,
		`{"a":{"b":[1,2,{"c":"d"}]}}`,
		long,
		// invalid or not one value
		`{`, `{"a":1} {"b":2}`, `{"a":1}x`, `not json`, `{"a":}`,
		// escapes can spell a literal the text does not show
		`{"k":"sk\u005flive_`+strings.Repeat("a", 16)+`"}`,
		`{"k":"line\nbreak"}`,
	)
	for name, sample := range secretShapeSamples {
		cases = append(cases,
			`{"note":"`+sample+`"}`,
			`{"list":["ok","`+sample+`"],"n":{"deep":"`+sample+` tail"}}`,
			`{"`+name+`":"safe"}`,
			`{"`+sample+`":"value"}`,
			`{"`+sample+`":"value","safe":"`+sample+`"}`,
			`{"note":"`+strings.ToUpper(sample)+`"}`,
		)
	}
	cases = append(cases,
		`{"sk_live_`+strings.Repeat("a", 16)+`":"value","[redacted:stripe_secret_key]":"keep"}`,
		`{"sk_live_`+strings.Repeat("a", 16)+`":"one","sk_live_`+strings.Repeat("b", 16)+`":"two"}`,
		`{"note":"BEARER `+strings.Repeat("h", 20)+`"}`, `{"note":"bearer `+strings.Repeat("h", 20)+`"}`,
	)
	for _, details := range cases {
		requireSamePreparedData(t, details, nil)
	}
	requireSamePreparedData(t, `{"secret":"v","a":{"b":"w"}}`, []string{"secret"})
	requireSamePreparedData(t, `{"secret":"v","a":{"b":"w"}}`, []string{"a.b"})
	requireSamePreparedData(t, `{"secret":"v"}`, []string{"missing"})
}

func FuzzPrepareRecordDataMatchesTheFullPass(f *testing.F) {
	for _, sample := range secretShapeSamples {
		f.Add(`{"note":"` + sample + `"}`)
		f.Add(sample)
	}
	f.Add(`{"run_id":"0198f4c2-7b1e-7c3a-9d21-5a4e8f6b1c30"}`)
	f.Add(`{"k":"sk_live_aaaaaaaaaaaaaaaa"}`)
	f.Add(`{"k":"BEARER aaaaaaaaaaaaaaaaaaaa"}`)
	f.Fuzz(func(t *testing.T, details string) {
		requireSamePreparedData(t, details, nil)
	})
}

// referenceRecordHash is the entry hash as recordCanonical defines it.
func referenceRecordHash(e *recordEntry) string {
	sum := sha256.Sum256([]byte(recordCanonical(recordCanonicalPrefix,
		e.ID, e.ProjectID, e.EnvironmentID, strconv.FormatInt(e.Seq, 10), e.Kind, e.Action,
		e.RunID, e.ActionID, e.SubjectType, e.SubjectID, e.ActorType, e.ActorID, e.ReasonCode,
		e.Data, e.DataHash, e.PrevHash, strconv.Itoa(e.KeyEpoch), strconv.Itoa(e.SchemaVersion),
		e.RemoteIP, e.UserAgent, e.RequestID, e.TraceID, e.CreatedAt.UTC().Format(time.RFC3339Nano),
	)))
	return hex.EncodeToString(sum[:])
}

func TestRecordEntryHashMatchesTheCanonicalForm(t *testing.T) {
	t.Parallel()
	zone := time.FixedZone("offset", -7*3600)
	entries := []recordEntry{
		{},
		{ID: "id", ProjectID: "p", Seq: 1, Kind: "audit", Action: "run.created", CreatedAt: time.Unix(1700000000, 0)},
		{
			ID: "0198f4c2-7b1e-7c3a-9d21-5a4e8f6b1c30", ProjectID: "0198f4c1-ff00-7a02-a1b4-6d5c3e2f8a90",
			EnvironmentID: "e", Seq: 9_223_372_036_854_775_807, Kind: "audit", Action: "a\nb", RunID: "r", ActionID: "x",
			SubjectType: "run", SubjectID: "s:1", ActorType: "user", ActorID: "u\x00", ReasonCode: "why",
			Data: `{"k":"v"}`, DataHash: strings.Repeat("a", 64), PrevHash: ZeroHash, KeyEpoch: 12, SchemaVersion: 3,
			RemoteIP: "203.0.113.9", UserAgent: "agent/1.0 é世", RequestID: "req", TraceID: "trace",
			CreatedAt: time.Date(2026, 12, 8, 11, 0, 0, 123456789, zone),
		},
		{Seq: -5, KeyEpoch: -1, CreatedAt: time.Date(1969, 7, 20, 20, 17, 0, 0, time.UTC)},
	}
	for i := range entries {
		assert.Equal(t, referenceRecordHash(&entries[i]), entries[i].hash(), "entry %d", i)
	}
}

func TestContainsFoldChecksTheWholeLiteralWindow(t *testing.T) {
	t.Parallel()
	cases := []struct {
		text  string
		lower string
		want  bool
	}{
		{"bearer", "bearer ", false},
		{"bearer x", "bearer ", true},
		{"aBEARER x", "bearer ", true},
		{"xxbearer", "bearer ", false},
		{"xxbearer ", "bearer ", true},
		{"", "bearer ", false},
		{"a", "bearer ", false},
		{"BEARER abcd", "bearer ", true},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, containsFold(tc.text, tc.lower), "string %q", tc.text)
		assert.Equal(t, tc.want, containsFoldBytes([]byte(tc.text), tc.lower), "bytes %q", tc.text)
	}
}

func TestPrepareRecordDataRedactsEndpointSigningSecretAndMapKeys(t *testing.T) {
	t.Parallel()
	secret := "esec_" + strings.Repeat("a", 64)
	prepared, err := PrepareRecordData("job.updated", json.RawMessage(`{"description":"credential `+secret+`","tags":{"sk_live_`+strings.Repeat("b", 16)+`":"x"}}`), nil, nil)
	require.NoError(t, err)
	assert.NotContains(t, string(prepared.Stored), secret)
	assert.NotContains(t, string(prepared.Stored), "sk_live_")
	assert.Contains(t, string(prepared.Stored), "[redacted:endpoint_signing_secret]")
	assert.Contains(t, string(prepared.Stored), "[redacted:stripe_secret_key]")
	assert.Contains(t, string(prepared.Stored), `"_redacted"`)
}
