package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const protocolSchemaURL = "https://strait.dev/protocol/workflow/v1/"

// protocolSchemas compiles the JSON schemas of protocol 1.0, the contract that the server and every client share
// (protocol/workflow/v1). The replay messages are JSON: no .proto file carries them.
func protocolSchemas(t *testing.T) map[string]*jsonschema.Schema {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", "protocol", "workflow", "v1", "schemas", "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	for _, name := range files {
		raw, err := os.ReadFile(name)
		require.NoError(t, err)
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		require.NoError(t, err)
		require.NoError(t, compiler.AddResource(protocolSchemaURL+filepath.Base(name), doc))
	}
	out := map[string]*jsonschema.Schema{}
	for _, name := range files {
		base := filepath.Base(name)
		schema, err := compiler.Compile(protocolSchemaURL + base)
		require.NoError(t, err)
		out[strings.TrimSuffix(base, ".json")] = schema
	}
	return out
}

func validateAgainst(t *testing.T, schema *jsonschema.Schema, body []byte) {
	t.Helper()
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(body))
	require.NoError(t, err, string(body))
	require.NoError(t, schema.Validate(doc), string(body))
}

// WFL-231: what the server sends fits the schemas of protocol 1.0: the call it makes, the answer to a save, a page
// of steps and a refusal. An optional field of a later minor version in a request changes neither the answer nor
// the protocol version the server names.
func TestProtocolMessages_WFL231_WhatTheServerSendsFitsTheSchemas(t *testing.T) {
	t.Parallel()
	schemas := protocolSchemas(t)

	t.Run("WFL-231 the body of a call fits call.json", func(t *testing.T) {
		t.Parallel()
		run := deadlineRun(func() *time.Time { d := time.Now().Add(time.Hour); return &d }(), 1, 3)
		raw, err := newLifecycleEngine(t, &lifecycleStore{}).Body(context.Background(), lifecycleScope(t, run.ProjectID), run,
			DefaultHTTPBudget, DefaultHTTPTimeout)
		require.NoError(t, err)
		validateAgainst(t, schemas["call"], raw)
	})

	// Each subtest builds its own router: the fake store records saves without a lock.
	token := callTokenFor(t, httpRun)

	t.Run("WFL-231 the answer to a save fits save-reply.json", func(t *testing.T) {
		t.Parallel()
		rec := postSave(t, stepRouter(&fakeStepStore{}), httpRun, token, "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		validateAgainst(t, schemas["save-reply"], rec.Body.Bytes())
	})

	t.Run("WFL-231 a page of steps fits steps-page.json", func(t *testing.T) {
		t.Parallel()
		rec := getSteps(t, stepRouter(&fakeStepStore{}), token, "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		validateAgainst(t, schemas["steps-page"], rec.Body.Bytes())
	})

	t.Run("WFL-231 a refusal fits error.json", func(t *testing.T) {
		t.Parallel()
		rec := postSave(t, stepRouter(&fakeStepStore{}), httpRun, token, "0.9")
		require.Equal(t, http.StatusBadRequest, rec.Code)
		validateAgainst(t, schemas["error"], rec.Body.Bytes())
	})

	t.Run("WFL-231 a field of a later minor version changes nothing", func(t *testing.T) {
		t.Parallel()
		body := `{"met":0,"future_field":{"a":1},"steps":[{"name":"charge","type":"run","state":"completed","result":{"id":1},"later":true}]}`
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sdk/v1/runs/"+httpRun+"/steps", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set(HeaderProtocol, ProtocolVersion)
		rec := httptest.NewRecorder()
		stepRouter(&fakeStepStore{}).ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, ProtocolVersion, rec.Header().Get(HeaderProtocol), "the version does not change")
		assert.Equal(t, "1.0", ProtocolVersion)
		validateAgainst(t, schemas["save-reply"], rec.Body.Bytes())
	})
}

// WFL-232: protocol 1.0 is the only version, so the version in use is the one that works, a client that names an
// older one is told to upgrade, and one that names a newer one is told the server is older. A request that names
// no version is current. The call the server makes names its own version.
func TestProtocolVersion_WFL232_AnOlderClientIsToldToUpgrade(t *testing.T) {
	t.Parallel()
	token := callTokenFor(t, httpRun)
	for _, tt := range []struct {
		version string
		status  int
		code    string
	}{
		{"", http.StatusOK, ""},
		{"1.0", http.StatusOK, ""},
		{"0.9", http.StatusBadRequest, CodeUpgradeRequired},
		{"0.1", http.StatusBadRequest, CodeUpgradeRequired},
		{"1.1", http.StatusBadRequest, CodeServerOlder},
	} {
		t.Run("WFL-232 version "+tt.version, func(t *testing.T) {
			t.Parallel()
			rec := postSave(t, stepRouter(&fakeStepStore{}), httpRun, token, tt.version)
			assert.Equal(t, tt.status, rec.Code, rec.Body.String())
			if tt.code != "" {
				assert.Contains(t, rec.Body.String(), `"`+tt.code+`"`)
			}
			assert.Equal(t, ProtocolVersion, rec.Header().Get(HeaderProtocol), "the answer names the version the server speaks")
		})
	}
	run := deadlineRun(nil, 1, 1)
	raw, err := newLifecycleEngine(t, &lifecycleStore{}).Body(context.Background(), lifecycleScope(t, run.ProjectID), run,
		DefaultHTTPBudget, DefaultHTTPTimeout)
	require.NoError(t, err)
	var body CallBody
	require.NoError(t, json.Unmarshal(raw, &body))
	assert.Equal(t, ProtocolVersion, body.Protocol)
}

// WFL-180: a save of a step.action or a step.approval, which belong to phase G, is answered unsupported_step_type
// and nothing is written. This is the default answer of WFL-Q23.
func TestSaveCheck_WFL180_ActionAndApprovalStepsAreRefusedBeforePhaseG(t *testing.T) {
	t.Parallel()
	for _, stepType := range []string{"action", "approval", "supervise"} {
		t.Run("WFL-180 step."+stepType, func(t *testing.T) {
			t.Parallel()
			refusal := checkSave(&SaveRequest{
				Met: new(0), Steps: []StepWrite{{Name: "x", Type: stepType, State: StepCompleted}}, validJSON: true,
			})
			require.NotNil(t, refusal)
			assert.Equal(t, CodeUnsupportedStepType, refusal.Code)
			assert.Equal(t, "steps[0].type", refusal.Field)
		})
	}
}
