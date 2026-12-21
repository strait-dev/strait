package workflowclient

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
)

// CLI-041 (the client half): describe_cases of signatures.json through serve(). A signed describe call is answered
// with the description; an unsigned one is 401 like any call; a describe call whose run id is not a dsc_ id is 400,
// and so is any other call whose run id is, because the header is not signed and the run id is. No customer code
// runs for any of them.
func TestCLI041_DescribeVectors(t *testing.T) {
	t.Parallel()
	var file struct {
		Body  string `json:"body"`
		Cases []struct {
			Name    string `json:"name"`
			Now     int64  `json:"now"`
			Secrets []struct {
				Secret string `json:"secret"`
			} `json:"secrets"`
			Headers map[string]string `json:"headers"`
			Body    *string           `json:"body"`
			Want    string            `json:"want"`
		} `json:"describe_cases"`
	}
	loadVectors(t, "signatures.json", &file)
	require.NotEmpty(t, file.Cases)
	for _, c := range file.Cases {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			body := file.Body
			if c.Body != nil {
				body = *c.Body
			}
			secrets := make([]string, len(c.Secrets))
			for i, s := range c.Secrets {
				secrets[i] = s.Secret
			}
			var runs atomic.Int32
			handler := NewHandler(Options{
				Secrets: secrets, API: "http://127.0.0.1:1", CodeVersion: "2026-12-14.1",
				Now: func() time.Time { return time.Unix(c.Now, 0) },
				Workflows: map[string]Workflow{"checkout": func(*Context, jsontext.Value) (any, error) {
					runs.Add(1)
					return "done", nil
				}},
			})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
			for name, value := range c.Headers {
				req.Header.Set(name, value)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			assert.Zero(t, runs.Load(), "no customer code runs for a describe call or a refusal")
			switch c.Want {
			case "describe":
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				var answer map[string]any
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
				assert.Equal(t, "1.0", answer["protocol"])
				assert.Equal(t, "2026-12-14.1", answer["code_version"])
			case "invalid_signature":
				assert.Equal(t, http.StatusUnauthorized, rec.Code)
				assert.Equal(t, c.Want, rec.Header().Get(headerRefusal))
			default:
				assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
				assert.Equal(t, c.Want, rec.Header().Get(headerRefusal))
			}
		})
	}
}

// CLI-041: the answer of a describe call has the shape the SDK sends: protocol, sdk, code_version, url (null without
// a per-build URL), workflows in the shape of a registration, and jobs with their schemas or null.
func TestCLI041_DescribeAnswersTheDescription(t *testing.T) {
	t.Parallel()
	now := time.Unix(1797156000, 0)
	answer := func(t *testing.T, opts Options) map[string]jsontext.Value {
		t.Helper()
		opts.Secrets = []string{flowSecret}
		opts.CodeVersion = "abc123"
		opts.Now = func() time.Time { return now }
		handler := NewHandler(opts)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(`{"type":"describe"}`))
		signDescribe(req, flowSecret, now)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, contentTypeJSON, rec.Header().Get("Content-Type"), "the content type of the answer") //nolint:testifylint // a header value, not encoded JSON
		var out map[string]jsontext.Value
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
		return out
	}

	t.Run("the default lists the workflows by slug and no job", func(t *testing.T) {
		t.Parallel()
		out := answer(t, Options{Workflows: map[string]Workflow{"b": nil, "a": nil}})
		assert.JSONEq(t, `"1.0"`, string(out["protocol"]))
		assert.JSONEq(t, `"strait-go-reference@1.0"`, string(out["sdk"]))
		assert.JSONEq(t, `"abc123"`, string(out["code_version"]))
		assert.JSONEq(t, `null`, string(out["url"]))
		assert.JSONEq(t, `[{"slug":"a"},{"slug":"b"}]`, string(out["workflows"]))
		assert.JSONEq(t, `[]`, string(out["jobs"]))
	})

	t.Run("a description is answered as given", func(t *testing.T) {
		t.Parallel()
		out := answer(t, Options{Describe: &Description{
			SDK: "@strait/ts@0.7.0", URL: "https://app-abc123.example.com/api/strait",
			Workflows: []DescribedWorkflow{{
				Slug: "send-invoice", InputSchema: jsontext.Value(`{"type":"object"}`), VersionGonePolicy: "hold",
			}},
			Jobs: []DescribedJob{
				{Slug: "resize", InputSchema: jsontext.Value(`{"type":"object"}`), ResultSchema: jsontext.Value(`null`)},
				{Slug: "noop"},
			},
		}})
		assert.JSONEq(t, `"@strait/ts@0.7.0"`, string(out["sdk"]))
		assert.JSONEq(t, `"https://app-abc123.example.com/api/strait"`, string(out["url"]))
		assert.JSONEq(t, `[{"slug":"send-invoice","input_schema":{"type":"object"},"version_gone_policy":"hold"}]`, string(out["workflows"]))
		assert.JSONEq(t, `[{"slug":"resize","input_schema":{"type":"object"},"result_schema":null},`+
			`{"slug":"noop","input_schema":null,"result_schema":null}]`, string(out["jobs"]))
	})
}

// signDescribe makes req a describe call signed with secret at now.
func signDescribe(req *http.Request, secret string, now time.Time) {
	body := []byte(`{"type":"describe"}`)
	timestamp := strconv.FormatInt(now.Unix(), 10)
	runID := DescribeRunPrefix + "01h455vb4pex5vsknk084sn02q"
	req.Header.Set(HeaderCall, CallDescribe)
	req.Header.Set(headerRunID, runID)
	req.Header.Set(headerTimestamp, timestamp)
	req.Header.Set(headerSignature, crypto.SignRequest([]byte(secret), timestamp, runID, body))
}
