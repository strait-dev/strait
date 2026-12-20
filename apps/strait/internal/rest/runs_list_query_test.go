package rest

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
)

const (
	testTargetID   = "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6d"
	testParentID   = "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6e"
	testScheduleID = "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6f"
)

func TestRunFilterOfTheQuery_REST127(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	cursor := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)

	filter, err := srv.runFilter(&ListRunsInput{
		Kind: "pipeline", TargetID: publicid.Encode(domain.IDPrefixPipeline, testTargetID), TopLevel: true,
		ParentRunID: testParentID, ScheduleID: testScheduleID,
		Status: "timed_out", Statuses: []string{"timed_out", "failed"},
		TagKey: "team", TagValue: "infra", TriggeredBy: "api", BatchID: "batch-1",
		PayloadContains: `{"customer":"acme"}`, DispatchMode: "worker", FailureReason: "unreachable",
		Limit: "17", Cursor: cursor.Format(time.RFC3339Nano),
	})

	require.NoError(t, err)
	require.NotNil(t, filter.Cursor)
	assert.True(t, filter.Cursor.CreatedAt.Equal(cursor))
	filter.Cursor = nil
	assert.Equal(t, store.RunFilter{
		Kinds: []domain.RunKind{domain.RunKindPipeline}, TargetID: testTargetID, ParentRunID: testParentID, ScheduleID: testScheduleID, TopLevel: true,
		Statuses: []domain.RunStateName{domain.RunStateFailed, domain.RunStateTimedOut},
		TagKey:   "team", TagValue: new("infra"), TriggeredBy: "api", BatchID: "batch-1",
		PayloadContains: json.RawMessage(`{"customer":"acme"}`), DispatchMode: domain.ExecutionModeWorker,
		FailureReason: domain.FailureReasonUnreachable, Limit: 18,
	}, filter, "one run more than the page, to learn whether another page exists")
}

func TestRunFilterOfTheQuery_Refusals(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	for name, tc := range map[string]struct {
		input ListRunsInput
		want  string
	}{
		"kind":                          {ListRunsInput{Kind: "cron"}, "kind is invalid"},
		"status":                        {ListRunsInput{Status: "done"}, "status is invalid"},
		"target":                        {ListRunsInput{TargetID: "nope"}, "target_id is invalid"},
		"target as a bare UUID":         {ListRunsInput{TargetID: testTargetID}, "target_id is invalid"},
		"target of a kind without runs": {ListRunsInput{TargetID: publicid.Encode(domain.IDPrefixRun, testTargetID)}, "target_id is invalid"},
		"tag value without key":         {ListRunsInput{TagValue: "infra"}, "tag_key is required"},
		"metadata value without key":    {ListRunsInput{MetadataValue: "prod"}, "metadata_key is required"},
		"tag and metadata":              {ListRunsInput{TagKey: "team", MetadataKey: "env"}, "mutually exclusive"},
		"payload":                       {ListRunsInput{PayloadContains: "{"}, "payload_contains must be valid JSON"},
		"dispatch mode":                 {ListRunsInput{DispatchMode: "invalid"}, "dispatch_mode is invalid"},
		"failure reason":                {ListRunsInput{FailureReason: "invalid"}, "failure_reason is invalid"},
		"cursor":                        {ListRunsInput{Cursor: "not-time"}, "cursor must be a next_cursor value or an RFC3339 timestamp"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := srv.runFilter(&tc.input)
			require.ErrorContains(t, err, tc.want)
			assert.True(t, isHumaStatusError(err, http.StatusBadRequest))
		})
	}
}
