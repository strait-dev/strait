//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestPrepareTriggerRequestBuildsState(t *testing.T) {
	t.Parallel()

	quota := &store.ProjectQuota{ProjectID: "project-1", Timezone: "UTC"}
	srv := newTestServer(t, &APIStoreMock{
		GetRunByIdempotencyKeyFunc: func(_ context.Context, jobID, key string) (*domain.JobRun, error) {
			require.Equal(t, "job-1", jobID)
			require.Equal(t, "idem-1", key)

			return nil, nil
		},
		GetProjectQuotaFunc: func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
			projectID := scope.ProjectID()
			require.Equal(t, "project-1",
				projectID)

			return quota, nil
		},
	}, &mockQueue{}, nil)
	job := &domain.Job{
		ID:        "job-1",
		ProjectID: "project-1",
		PayloadSchema: json.RawMessage(
			`{"type":"object","required":["a"],"properties":{"a":{"type":"number"},"b":{"type":"number"}}}`,
		),
	}
	req := TriggerRequest{
		Payload:  json.RawMessage(`{"b":2,"a":1}`),
		Priority: 4,
		Tags:     map[string]string{"source": "test"},
	}

	state, idempotencyHit, err := srv.prepareTriggerRequest(context.Background(), &TriggerJobInput{
		XIdempotencyKey: "idem-1",
	}, job, req)
	require.NoError(t, err)
	require.Nil(t, idempotencyHit)
	require.Equal(t, job, state.job)
	require.Equal(t, "idem-1", state.
		idempotencyKey,
	)
	require.Equal(t, `{"a":1,"b":2}`,
		string(
			state.
				payload))
	require.NotEmpty(t, state.
		payloadHash,
	)
	require.NotNil(t, state.projectQuota)
	require.False(t, state.projectQuota.
		ProjectID !=
		quota.ProjectID ||
		state.projectQuota.Timezone !=
			quota.Timezone)
}

func TestCanonicalizePayloadFastPathForEmptyObject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		payload json.RawMessage
	}{
		{name: "empty", payload: nil},
		{name: "literal empty object", payload: json.RawMessage(`{}`)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			canonical, hash, err := canonicalizePayload(tt.payload)

			require.NoError(t, err)
			require.Equal(t, `{}`, string(canonical))
			require.Equal(t, canonicalEmptyPayloadHash, hash)
		})
	}
}

func BenchmarkCanonicalizePayload(b *testing.B) {
	payload := json.RawMessage(`{"z":3,"a":1,"nested":{"b":2,"a":1},"items":[{"id":"run-1","ok":true},{"id":"run-2","ok":false}]}`)

	b.ReportAllocs()
	for b.Loop() {
		canonical, hash, err := canonicalizePayload(payload)
		if err != nil {
			b.Fatal(err)
		}
		if len(canonical) == 0 || len(hash) != 64 {
			b.Fatalf("canonicalizePayload() returned len(canonical)=%d len(hash)=%d", len(canonical), len(hash))
		}
	}
}

func TestCanonicalizePayloadRejectsExcessiveNesting(t *testing.T) {
	t.Parallel()

	deep := make([]byte, 0, maxTriggerPayloadJSONDepth*2+2)
	deep = append(deep, []byte(`{"a":`)...)
	for range maxTriggerPayloadJSONDepth {
		deep = append(deep, '[')
	}
	for range maxTriggerPayloadJSONDepth {
		deep = append(deep, ']')
	}
	deep = append(deep, '}')

	_, _, err := canonicalizePayload(json.RawMessage(deep))
	require.Error(t, err)
	require.Contains(t, err.Error(), "nests deeper")
}

func TestCanonicalizePayloadEmptyUsesDefaultObject(t *testing.T) {
	t.Parallel()

	canonical, hash, err := canonicalizePayload(nil)
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(canonical))
	require.Equal(t, canonicalEmptyPayloadHash, hash)
}

func TestCanonicalizePayloadSortsNestedObjectKeys(t *testing.T) {
	t.Parallel()

	canonical, _, err := canonicalizePayload(json.RawMessage(
		`{"z":3,"a":1,"nested":{"b":2,"a":1},"items":[{"z":2,"a":1}]}`,
	))
	require.NoError(t, err)
	require.JSONEq(t,
		`{"a":1,"items":[{"a":1,"z":2}],"nested":{"a":1,"b":2},"z":3}`,
		string(canonical))
}

func TestCanonicalizePayloadPreservesJSONMarshalStringEscaping(t *testing.T) {
	t.Parallel()

	canonical, _, err := canonicalizePayload(json.RawMessage(`{"html":"<>&","quote":"\""}`))
	require.NoError(t, err)
	require.JSONEq(t,
		`{"html":"\u003c\u003e\u0026","quote":"\""}`,
		string(canonical))
}

func TestCanonicalizePayloadDuplicateKeysFallbackToJSONDecoderSemantics(t *testing.T) {
	t.Parallel()

	canonical, _, err := canonicalizePayload(json.RawMessage(`{"a":1,"a":2}`))
	require.NoError(t, err)
	require.JSONEq(t, `{"a":2}`, string(canonical))
}

func BenchmarkCanonicalizePayloadEmpty(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		canonical, hash, err := canonicalizePayload(nil)
		if err != nil {
			b.Fatal(err)
		}
		if string(canonical) != "{}" || len(hash) != 64 {
			b.Fatalf("canonicalizePayload() returned canonical=%q len(hash)=%d", string(canonical), len(hash))
		}
	}
}

func TestPrepareTriggerRequestReturnsIdempotencyHitBeforeQuota_RUNS202(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{
		GetRunByIdempotencyKeyFunc: func(_ context.Context, jobID, key string) (*domain.JobRun, error) {
			require.Equal(t, "job-1", jobID)
			require.Equal(t, "idem-hit", key)

			return &domain.JobRun{ID: "run-existing", Status: domain.RunStateQueued}, nil
		},
		GetProjectQuotaFunc: func(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
			require.Fail(t,

				"GetProjectQuota must not run when idempotency hits")
			return nil, nil
		},
	}, &mockQueue{}, nil)

	state, idempotencyHit, err := srv.prepareTriggerRequest(context.Background(), &TriggerJobInput{
		XIdempotencyKey: "idem-hit",
	}, &domain.Job{ID: "job-1", ProjectID: "project-1"}, TriggerRequest{Payload: json.RawMessage(`{"ok":true}`)})
	require.NoError(t, err)
	require.Nil(t, state)

	assertIdempotencyResponse(t, idempotencyHit, "run-existing", domain.RunStateQueued)
}
