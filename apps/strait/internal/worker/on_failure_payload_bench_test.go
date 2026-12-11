package worker

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestMarshalOnFailurePayload(t *testing.T) {
	t.Parallel()

	payload, err := marshalOnFailurePayload(
		&domain.Job{ID: "job-1"},
		&domain.JobRun{
			ProjectID:     testProjectID,
			ID:            "run-1",
			Status:        domain.RunStateDeadLetter,
			FailureReason: domain.FailureReasonJobError,
			Attempt:       2,
			Payload:       json.RawMessage(`{"input":"data"}`),
		},
		"segfault",
	)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"source_job_id":"job-1",
		"source_run_id":"run-1",
		"error":"segfault",
		"failure_reason":"job_error",
		"status":"dead_letter",
		"attempt":2,
		"original_input":{"input":"data"}
	}`, string(payload))
}

func TestMarshalOnFailurePayloadNilOriginalInput(t *testing.T) {
	t.Parallel()

	payload, err := marshalOnFailurePayload(
		&domain.Job{ID: "job-1"},
		&domain.JobRun{
			ProjectID: testProjectID,
			ID:        "run-1",
			Status:    domain.RunStateDeadLetter,
			Attempt:   1,
		},
		"failed",
	)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"source_job_id":"job-1",
		"source_run_id":"run-1",
		"error":"failed",
		"failure_reason":"",
		"status":"dead_letter",
		"attempt":1,
		"original_input":null
	}`, string(payload))
}

func TestMarshalOnFailurePayloadInvalidOriginalInput(t *testing.T) {
	t.Parallel()

	_, err := marshalOnFailurePayload(
		&domain.Job{ID: "job-1"},
		&domain.JobRun{
			ProjectID: testProjectID,
			ID:        "run-1",
			Status:    domain.RunStateDeadLetter,
			Attempt:   1,
			Payload:   json.RawMessage(`{`),
		},
		"failed",
	)
	require.Error(t, err)
}

func BenchmarkMarshalOnFailurePayload(b *testing.B) {
	job := &domain.Job{ID: "job-1"}
	run := &domain.JobRun{
		ProjectID:     testProjectID,
		ID:            "run-1",
		Status:        domain.RunStateDeadLetter,
		FailureReason: domain.FailureReasonJobError,
		Attempt:       3,
		Payload:       json.RawMessage(`{"order_id":"123","nested":{"amount":42}}`),
	}

	b.ReportAllocs()
	for b.Loop() {
		payload, err := marshalOnFailurePayload(job, run, "connection refused")
		if err != nil {
			b.Fatal(err)
		}
		if len(payload) == 0 {
			b.Fatal("empty payload")
		}
	}
}
