package v1_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
)

const schemaURL = "https://strait.dev/protocol/workflow/v1/"

// TestWorkflowProtocolVectors keeps the files that every client and the server test against true to
// each other: the schemas, the vectors, the examples, and the signing code of this repository.
func TestWorkflowProtocolVectors(t *testing.T) {
	t.Parallel()

	t.Run("WFL-231 each message is accepted or refused by its schema", func(t *testing.T) {
		t.Parallel()
		var file struct{ Valid, Invalid []message }
		load(t, "testdata/vectors/messages.json", &file)
		require.NotEmpty(t, file.Valid)
		require.NotEmpty(t, file.Invalid)
		schemas, closed := compile(t, false), compile(t, true)
		for _, m := range file.Valid {
			require.Contains(t, schemas, m.Schema, m.Name)
			require.NoError(t, schemas[m.Schema].Validate(parse(t, m.Body)), m.Name)
			// The schemas accept a field they do not know, so a misspelled one would pass them.
			if !strings.Contains(m.Name, "later minor version") {
				require.NoError(t, closed[m.Schema].Validate(parse(t, m.Body)), m.Name)
			}
		}
		for _, m := range file.Invalid {
			require.Contains(t, schemas, m.Schema, m.Name)
			assert.Error(t, schemas[m.Schema].Validate(parse(t, m.Body)), m.Name)
		}
	})

	t.Run("WFL-231 the examples hold only valid messages, and met and blocked fit", func(t *testing.T) {
		t.Parallel()
		files, err := filepath.Glob("testdata/examples/*.json")
		require.NoError(t, err)
		require.Len(t, files, 5)
		closed := compile(t, true)
		var errorFile errorsFile
		load(t, "errors.json", &errorFile)
		for _, name := range files {
			var file struct{ Exchange []message }
			load(t, name, &file)
			for i, m := range file.Exchange {
				if m.Schema == "" {
					continue
				}
				require.Contains(t, closed, m.Schema, name)
				require.NoError(t, closed[m.Schema].Validate(parse(t, m.Body)), "%s, message %d", name, i+1)
				switch m.Schema {
				case "call":
					var call struct {
						Journal []step `json:"journal"`
						Steps   int    `json:"steps"`
					}
					require.NoError(t, json.Unmarshal(m.Body, &call))
					assert.Len(t, call.Journal, call.Steps, "%s, message %d", name, i+1)
				case "error":
					var body struct {
						Error errorCode `json:"error"`
					}
					require.NoError(t, json.Unmarshal(m.Body, &body))
					assert.True(t, slices.ContainsFunc(errorFile.Save, func(e errorCode) bool {
						return e.Code == body.Error.Code && e.Status == m.Status
					}), "%s: %s", name, body.Error.Code)
				case "save-reply":
					var save, reply struct {
						Steps []json.RawMessage `json:"steps"`
						Saved []json.RawMessage `json:"saved"`
					}
					require.NoError(t, json.Unmarshal(m.Body, &reply))
					// The last message with a schema before a reply is its request.
					for j := i - 1; j >= 0; j-- {
						if file.Exchange[j].Schema == "save-request" {
							require.NoError(t, json.Unmarshal(file.Exchange[j].Body, &save))
							break
						}
					}
					assert.Len(t, reply.Saved, len(save.Steps), "%s, message %d", name, i+1)
				}
			}
		}
	})

	t.Run("DUR-096 the key of a step is the same in every language", func(t *testing.T) {
		t.Parallel()
		var file struct {
			RunIdempotencyKey string `json:"run_idempotency_key"`
			Keys              []struct {
				Name, Branch, Step, Hashed, Key string
				Counter                         int
				IdempotencyKey                  string `json:"idempotency_key"`
			}
			Branches []struct {
				Parent, Group, Label, Branch string
				Counter                      int
			}
			InvalidNames []struct{ Why, Step string } `json:"invalid_names"`
		}
		load(t, "testdata/vectors/step-keys.json", &file)
		seen := map[string]string{}
		for _, c := range file.Keys {
			hashed := stepKeyInput(c.Branch, c.Step, c.Counter)
			sum := sha256.Sum256(hashed)
			assert.Equal(t, c.Hashed, hex.EncodeToString(hashed), c.Name)
			assert.Equal(t, c.Key, hex.EncodeToString(sum[:16]), c.Name)
			assert.Equal(t, c.IdempotencyKey, file.RunIdempotencyKey+"_"+c.Key, c.Name)
			assert.True(t, validName(c.Step), c.Name)
			assert.Empty(t, seen[c.Key], "%s has the key of another step", c.Name)
			seen[c.Key] = c.Name
		}
		escape := strings.NewReplacer("%", "%25", "/", "%2F", ":", "%3A")
		for _, c := range file.Branches {
			got := escape.Replace(c.Group) + ":" + strconv.Itoa(c.Counter) + ":" + escape.Replace(c.Label)
			assert.Equal(t, c.Branch, path.Join(c.Parent, got))
		}
		for _, c := range file.InvalidNames {
			assert.False(t, validName(c.Step), c.Why)
		}
	})

	t.Run("SEC-051 SEC-057 a call is accepted only with a fresh signature of its exact bytes", func(t *testing.T) {
		t.Parallel()
		var file struct {
			ToleranceSeconds int `json:"tolerance_seconds"`
			Body             string
			Cases            []struct {
				Name    string
				Now     int64
				Secrets []struct{ Secret string }
				Headers map[string]string
				Body    *string
				Want    string
			}
		}
		load(t, "testdata/vectors/signatures.json", &file)
		assert.Equal(t, crypto.WebhookTimestampTolerance, time.Duration(file.ToleranceSeconds)*time.Second)
		call := compile(t, true)["call"]
		require.NoError(t, call.Validate(parse(t, []byte(file.Body))))
		for _, c := range file.Cases {
			body := file.Body
			if c.Body != nil {
				body = *c.Body
			}
			secrets := make([]string, len(c.Secrets))
			for i, s := range c.Secrets {
				secrets[i] = s.Secret
			}
			assert.Equal(t, c.Want, checkCall(secrets, c.Headers, []byte(body), time.Unix(c.Now, 0)), c.Name)
		}
		good := file.Cases[0]
		assert.Equal(t, good.Headers["X-Strait-Signature"], crypto.SignRequest([]byte(good.Secrets[0].Secret),
			good.Headers["X-Strait-Timestamp"], good.Headers["X-Run-Id"], []byte(file.Body)))
	})

	t.Run("WFL-231 changed code is found before new work runs", func(t *testing.T) {
		t.Parallel()
		var file struct {
			Cases []struct {
				Name          string
				Code, Journal []step
				Want          string
				Met           int
			}
		}
		load(t, "testdata/vectors/replay.json", &file)
		for _, c := range file.Cases {
			got, met := replay(c.Code, c.Journal)
			assert.Equal(t, c.Want, got, c.Name)
			assert.Equal(t, c.Met, met, c.Name)
		}
	})

	t.Run("WFL-231 the calls and saves of flows.json keep their schemas", func(t *testing.T) {
		t.Parallel()
		var file struct {
			Call  map[string]json.RawMessage
			Cases []struct {
				Name string
				Call map[string]json.RawMessage
				Want struct{ Saves []json.RawMessage }
			}
		}
		load(t, "testdata/vectors/flows.json", &file)
		require.NotEmpty(t, file.Cases)
		closed := compile(t, true)
		for _, c := range file.Cases {
			call := maps.Clone(file.Call)
			maps.Copy(call, c.Call)
			body, err := json.Marshal(call)
			require.NoError(t, err)
			require.NoError(t, closed["call"].Validate(parse(t, body)), c.Name)
			for i, save := range c.Want.Saves {
				require.NoError(t, closed["save-request"].Validate(parse(t, save)), "%s, save %d", c.Name, i+1)
			}
		}
	})

	t.Run("PROTO-040 the limits and codes agree with the schemas and the server", func(t *testing.T) {
		t.Parallel()
		var limits struct {
			Limits map[string]struct{ Value int64 }
		}
		load(t, "limits.json", &limits)
		limit := func(name string) int64 {
			require.Contains(t, limits.Limits, name)
			return limits.Limits[name].Value
		}
		assert.EqualValues(t, domain.InlineValueLimit, limit("inline_bytes_max"))
		assert.EqualValues(t, domain.MaxValueSize, limit("value_bytes"))
		assert.EqualValues(t, domain.MaxDeclaredErrorBytes, limit("error_bytes"))
		assert.EqualValues(t, crypto.WebhookTimestampTolerance/time.Second, limit("signature_window_seconds"))
		// A captured call must be remembered for as long as its signature can be fresh, which is from
		// one window before its time to one after it.
		assert.GreaterOrEqual(t, limit("duplicate_memory_seconds"), 2*limit("signature_window_seconds"))

		var request struct {
			Properties struct {
				Steps struct{ MaxItems int64 }
			}
		}
		load(t, "schemas/save-request.json", &request)
		assert.Equal(t, request.Properties.Steps.MaxItems, limit("save_request_steps"))
		var register struct {
			Properties struct {
				Workflows struct{ MaxItems int64 }
			}
		}
		load(t, "schemas/register-request.json", &register)
		assert.Equal(t, register.Properties.Workflows.MaxItems, limit("register_workflows"))

		var codes errorsFile
		load(t, "errors.json", &codes)
		var refusal struct {
			Properties struct {
				Refusal struct{ Enum []string }
			}
		}
		load(t, "schemas/refusal.json", &refusal)
		names := make([]string, len(codes.Refusals))
		for i, r := range codes.Refusals {
			names[i] = r.Code
		}
		assert.ElementsMatch(t, refusal.Properties.Refusal.Enum, names)
		types := map[string]bool{}
		for _, e := range codes.Types {
			assert.Truef(t, domain.FailureReason(e.Reason).Valid(), "%s: %s", e.Type, e.Reason)
			types[e.Type] = true
		}
		for _, e := range codes.Save {
			if _, name, found := strings.Cut(e.Client, "strait."); found {
				assert.True(t, types["strait."+name], e.Code)
			}
		}
	})
}

type message struct {
	Name, Schema string
	Status       int
	Body         json.RawMessage
}

type errorCode struct {
	Code   string `json:"code"`
	Client string `json:"client"`
	Status int    `json:"status"`
}

type errorsFile struct {
	Save, Refusals []errorCode
	Types          []struct{ Type, Reason string }
}

type step struct {
	Branch  string `json:"branch"`
	Name    string `json:"name"`
	Type    string `json:"type"`
	State   string `json:"state"`
	Counter int    `json:"counter"`
}

func (s step) key() [3]string { return [3]string{s.Branch, s.Name, strconv.Itoa(s.Counter)} }

// replay walks what the code asks for over the journal, as a client does before it runs a step.
func replay(code, journal []step) (result string, count int) {
	rows := map[[3]string]step{}
	for _, row := range journal {
		rows[row.key()] = row
	}
	met := map[[3]string]bool{}
	stopped, at := map[string]bool{}, "end"
	for _, s := range code {
		if stopped[s.Branch] {
			continue
		}
		row, ok := rows[s.key()]
		switch {
		case ok && row.Type != s.Type:
			return "code_changed", len(met)
		case !ok:
			stopped[s.Branch], at = true, "new_work"
			continue
		case row.State == "waiting" || row.State == "running":
			stopped[s.Branch] = true
			if at == "end" {
				at = "blocked"
			}
		}
		met[s.key()] = true
		if s.Type == "all" || s.Type == "race" || s.Type == "select" {
			prefix := s.Name + ":" + strconv.Itoa(s.Counter) + ":"
			if s.Branch != "" {
				prefix = s.Branch + "/" + prefix
			}
			for key, under := range rows {
				if strings.HasPrefix(under.Branch, prefix) {
					met[key] = true
				}
			}
		}
	}
	if len(met) != len(rows) {
		return "code_changed", len(met)
	}
	return at, len(met)
}

// checkCall is what serve() does with a request before it reads a value of its body.
func checkCall(secrets []string, headers map[string]string, body []byte, now time.Time) string {
	result := "invalid_signature"
	for _, secret := range secrets {
		for _, name := range []string{"X-Strait-Signature", "X-Strait-Signature-Previous"} {
			err := crypto.VerifyRequestSignature(crypto.SigningSecrets{Current: crypto.NewSecretString(secret)},
				headers["X-Strait-Timestamp"], headers["X-Run-Id"], body, headers[name], now)
			if errors.Is(err, crypto.ErrStale) {
				return "stale_signature"
			}
			if err == nil {
				result = "ok"
			}
		}
	}
	if result != "ok" {
		return result
	}
	var signed map[string]any
	if json.Unmarshal(body, &signed) != nil {
		return "invalid_call"
	}
	for header, field := range map[string]string{
		"X-Run-Id": "run_id", "Strait-Deadline": "deadline", "Strait-Idempotency-Key": "idempotency_key",
	} {
		if got, ok := headers[header]; ok && got != signed[field] {
			return "invalid_signature"
		}
	}
	return "ok"
}

func stepKeyInput(branch, name string, counter int) []byte {
	var out []byte
	for _, part := range []string{"strait.workflow.step-key.v1", branch, name, strconv.Itoa(counter)} {
		out = binary.BigEndian.AppendUint64(out, uint64(len(part)))
		out = append(out, part...)
	}
	return out
}

func validName(name string) bool {
	return name != "" && utf8.RuneCountInString(name) <= 255 && !strings.ContainsFunc(name, unicode.IsControl)
}

// compile returns the schemas by name. A closed schema refuses the fields it does not name.
func compile(t *testing.T, closed bool) map[string]*jsonschema.Schema {
	t.Helper()
	files, err := filepath.Glob("schemas/*.json")
	require.NoError(t, err)
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	for _, name := range files {
		raw, err := os.ReadFile(name)
		require.NoError(t, err)
		doc := parse(t, raw)
		if closed {
			closeObjects(doc)
		}
		require.NoError(t, compiler.AddResource(schemaURL+filepath.Base(name), doc))
	}
	out := map[string]*jsonschema.Schema{}
	for _, name := range files {
		base := filepath.Base(name)
		schema, err := compiler.Compile(schemaURL + base)
		require.NoError(t, err)
		out[strings.TrimSuffix(base, ".json")] = schema
	}
	return out
}

// closeObjects forbids unknown fields in each object schema. A part under allOf, if and the like only
// names the fields it speaks of, so it stays open.
func closeObjects(node any) {
	switch node := node.(type) {
	case []any:
		for _, item := range node {
			closeObjects(item)
		}
	case map[string]any:
		if _, named := node["properties"].(map[string]any); named && node["type"] == "object" {
			if _, set := node["additionalProperties"]; !set {
				node["additionalProperties"] = false
			}
		}
		for key, value := range node {
			switch key {
			case "allOf", "anyOf", "oneOf", "if", "then", "else", "not":
			default:
				closeObjects(value)
			}
		}
	}
}

func parse(t *testing.T, raw []byte) any {
	t.Helper()
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	require.NoError(t, err)
	return doc
}

func load(t *testing.T, name string, into any) {
	t.Helper()
	raw, err := os.ReadFile(name)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, into), name)
}
