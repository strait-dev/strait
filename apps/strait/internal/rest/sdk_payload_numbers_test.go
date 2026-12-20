package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// Customer code reads the payload the trigger stored, number for number.
func TestSDKGetPayload_KeepsLargeNumbers(t *testing.T) {
	t.Parallel()

	const payload = `{"order_id":9007199254740993,"amount":12345678901234567890.12}`
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{
				ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1,
				Payload: json.RawMessage(payload),
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, sdkRequest(t, http.MethodGet, "/v2/sdk/runs/run-1/payload", "run-1", ""))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "9007199254740993")
	assert.Contains(t, rec.Body.String(), "12345678901234567890.12")
}

func TestSDKGetPayload_ReturnsTheStoredJSON(t *testing.T) {
	t.Parallel()

	for name, payload := range map[string]string{
		"decimals":           `{"price":19.990,"tiny":0.000000000000000000000000000001}`,
		"exponents":          `{"mass":6.02214076e23,"small":1E-400,"big":1e400}`,
		"markup":             `{"html":"<b>a & b</b>"}`,
		"unicode separators": `{"text":"line\u2028para\u2029"}`,
		"a bare number":      `9007199254740993`,
		"null":               `null`,
		"key order":          `{"b":1,"a":2}`,
	} {
		t.Run("REST-500 "+name, func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{
						ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1,
						Payload: json.RawMessage(payload),
					}, nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, sdkRequest(t, http.MethodGet, "/v2/sdk/runs/run-1/payload", "run-1", ""))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

			decode := func(raw []byte) any {
				var value any
				decoder := json.NewDecoder(bytes.NewReader(raw))
				decoder.UseNumber()
				require.NoError(t, decoder.Decode(&value))
				return value
			}
			assert.Equal(t, decode([]byte(payload)), decode(rec.Body.Bytes()))
		})
	}
}

func TestCustomerJSONKeepsItsNumbers(t *testing.T) {
	t.Parallel()

	t.Run("REST-501 a deployment manifest is stored digit for digit", func(t *testing.T) {
		t.Parallel()
		var stored json.RawMessage
		ms := &APIStoreMock{
			CreateDeploymentVersionFunc: func(_ context.Context, d *domain.DeploymentVersion) error {
				stored = d.Manifest
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, "/v2/deployments",
			`{"project_id":"proj-1","environment":"production","runtime":"node","artifact_uri":"https://example.com/a.tgz","manifest":{"build":9007199254740993}}`, "proj-1"))
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.JSONEq(t, `{"build":9007199254740993}`, string(stored))
		assert.Contains(t, string(stored), "9007199254740993")
	})

	t.Run("REST-502 an edit of the last digit of a large number is a change of a pipeline", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			a, b string
			same bool
		}{
			{`{"id":9007199254740992}`, `{"id":9007199254740993}`, false},
			{`{"id":[-1.10]}`, `{"id":[-1.1]}`, true},
			{`{"n":1e3,"z":0.0}`, `{"z":-0,"n":1000}`, true},
			{`{"n":0.001}`, `{"n":1e-3}`, true},
			{`{"n":10}`, `{"n":1}`, false},
			{`{}`, ``, false},
			{`null`, ``, true},
		} {
			assert.Equal(t, tc.same, pipelineDefinitionJSONEqual(json.RawMessage(tc.a), json.RawMessage(tc.b)), "%s and %s", tc.a, tc.b)
		}
	})

	t.Run("REST-503 the audit entry of a job edit keeps the numbers of its schema", func(t *testing.T) {
		t.Parallel()
		schema := json.RawMessage(`{"const":9007199254740993}`)
		changes := sanitizedJobUpdateAuditChanges(UpdateJobRequest{PayloadSchema: &schema})
		encoded, err := appendAuditJSONMap(nil, changes)
		require.NoError(t, err)
		assert.Contains(t, string(encoded), "9007199254740993")
	})
}
