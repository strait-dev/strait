package rest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
)

// textFields is the fields of requests and answers that are named as an id and hold none of Strait.
var textFields = []string{
	"AuditEvent.request_id",
	"AuditEvent.trace_id",
	"DAGNode.id",
	"JobRun.trace_id",
	"MemberResponse.user_id",
	"OrganizationMember.user_id",
	"PipelineRun.trace_id",
	"ResourcePolicy.user_id",
	"RevokedSessions.session_ids",
	"Run.trace_id",
	"RunAttempt.worker_id",
	"RunSummary.trace_id",
	"SDKStreamChunkRequest.stream_id",
	"TagPolicy.user_id",
	"Worker.id",
	"WorkerTask.worker_id",
	"WorkflowRunResponse.trace_id",
	"assignMemberRequest.user_id",
	"bulkAssignMemberResult.user_id",
	"createResourcePolicyRequest.user_id",
	"createTagPolicyRequest.user_id",
	"orgMemberEntry.user_id",
	"revokeSessionsRequest.session_ids",
}

// TestREST029_EveryIDFieldHasARule keeps a new field with an id from being sent as a bare UUID: it needs a rule in
// fieldIDs or typeIDs, or a line in textFields that says its text is not ours.
func TestREST029_EveryIDFieldHasARule(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	var without []string
	seen := map[reflect.Type]bool{}
	for _, op := range srv.operations().ops {
		for _, message := range []reflect.Type{op.in, op.out} {
			if body, ok := message.FieldByName("Body"); ok {
				without = append(without, idsWithoutRule(body.Type, seen)...)
			}
		}
	}
	slices.Sort(without)
	assert.Equal(t, textFields, slices.Compact(without))
}

func idsWithoutRule(t reflect.Type, seen map[reflect.Type]bool) []string {
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map:
		return idsWithoutRule(t.Elem(), seen)
	case reflect.Struct:
	default:
		return nil
	}
	if seen[t] {
		return nil
	}
	seen[t] = true
	var without []string
	for field, name := range sentFields(t) {
		if namedAsID(name) && holdsText(field.Type) && ruleOf(t, name) == nil {
			without = append(without, t.Name()+"."+name)
		}
		without = append(without, idsWithoutRule(field.Type, seen)...)
	}
	return without
}

func namedAsID(name string) bool {
	return name == "id" || name == "ids" || strings.HasSuffix(name, "_id") || strings.HasSuffix(name, "_ids") ||
		strings.HasSuffix(name, "_by") && name != "triggered_by" && name != "decided_by" || strings.HasSuffix(name, "cursor")
}

// listsWithoutRowIDs is the rows of the lists that are read whole, or whose cursor holds a name or a place.
var listsWithoutRowIDs = strings.Fields(`AnomalyAlert BudgetStatus CostByTrigger CostHistoryEntry CostHold CostTrendPoint
	EventVolumeBucket JobComparison JobHistoryBucket JobReliability PipelineCompletionBucket ProjectCostEntry
	RunDurationBucket RunFailureReason RunState RunTimelineBucket RunsByTrigger RunsByVersion StepDuration TagCost
	TagSummary TopFailingEndpoint TopFailingJob TopFailingTag WebhookEndpointStats WebhookHealthBucket Worker`)

// TestREST029_EveryCursorHasTheIDOfItsRow keeps the id in a cursor in the form the rows of its list have.
func TestREST029_EveryCursorHasTheIDOfItsRow(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	var without []string
	for _, op := range srv.operations().ops {
		body, ok := op.out.FieldByName("Body")
		if !ok || body.Type.Kind() != reflect.Struct {
			continue
		}
		rows, listed := body.Type.FieldByName("Data")
		if _, pages := body.Type.FieldByName("NextCursor"); !pages || !listed {
			continue
		}
		if row := rowOf(rows.Type); typeIDs[row][jsonID] == nil {
			without = append(without, row.Name())
		}
	}
	slices.Sort(without)
	assert.Equal(t, listsWithoutRowIDs, slices.Compact(without))
}

// TestREST030_AnOrganizationIDIsText: the id of an organization is the one of the sign-in service: no prefix is read from it or put on it.
func TestREST030_AnOrganizationIDIsText(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"Hj3kQz", domain.NewIDString(), publicid.Encode(domain.IDPrefixOrganization, domain.NewIDString())} {
		var read CreateProjectRequest
		raw := mustJSONBytes(t, map[string]string{"organization_id": id, "name": "orders"})
		require.NoError(t, decodeJSONBody(raw, reflect.ValueOf(&read).Elem(), unknownRefused, true))
		assert.Equal(t, id, read.OrgID)
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/organizations/"+id, nil)
		path, _, refusal := (&Server{}).canonicalPathValue(r, fieldOrgID, id)
		assert.Empty(t, refusal)
		assert.Equal(t, id, path)
		assert.JSONEq(t, `{"organization_id":"`+id+`"}`, string(mustJSONBytes(t, publicAnswer(struct {
			OrgID string `json:"organization_id"`
		}{id}))))
	}
}

// TestREST030_AnIDOfABodyOrAQuery reads ids in a query and in a body as in a path: its own prefix, 404 for the id of
// another kind of thing and 400 for text that is no id.
func TestREST030_AnIDOfABodyOrAQuery(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString()
	query := func(text string) (string, error) {
		var input ListRunsInput
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/runs?schedule_id="+url.QueryEscape(text), nil)
		err := extractParams(r, &input, true)
		return input.ScheduleID, err
	}
	body := func(text string) (string, error) {
		var read UpdateJobRequest
		raw := mustJSONBytes(t, map[string]string{"environment_id": text})
		err := decodeJSONBody(raw, reflect.ValueOf(&read).Elem(), unknownRefused, true)
		if read.EnvironmentID == nil {
			return "", err
		}
		return *read.EnvironmentID, err
	}
	list := func(text string) (string, error) {
		var read BatchJobIDsRequest
		raw := mustJSONBytes(t, map[string][]string{"job_ids": {text}})
		err := decodeJSONBody(raw, reflect.ValueOf(&read).Elem(), unknownRefused, true)
		return strings.Join(read.IDs, ","), err
	}
	for name, where := range map[string]struct {
		read    func(string) (string, error)
		prefix  domain.IDPrefix
		missing string
	}{
		"a query":              {query, domain.IDPrefixSchedule, "schedule not found"},
		"a field of a body":    {body, domain.IDPrefixEnvironment, messageEnvironmentNotFound},
		"a list inside a body": {list, domain.IDPrefixJob, messageJobNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := where.read(publicid.Encode(where.prefix, id))
			require.NoError(t, err)
			assert.Equal(t, id, got)

			_, err = where.read(publicid.Encode(domain.IDPrefixRun, id))
			assertRefusedID(t, err, http.StatusNotFound, where.missing)
			_, err = where.read("thing_" + id)
			assertRefusedID(t, err, http.StatusBadRequest, store.MalformedIDMessage)
		})
	}
	_, err := list("")
	assertRefusedID(t, err, http.StatusBadRequest, store.MalformedIDMessage)
}

func assertRefusedID(t *testing.T, err error, status int, message string) {
	t.Helper()
	var refused *typedAPIError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, status, refused.status)
	assert.Equal(t, message, refused.apiError.Message)
}

// TestREST029_TheAnswerLeavesWhatIsNotOurs keeps the JSON of the customer, names and the value itself as they are.
func TestREST029_TheAnswerLeavesWhatIsNotOurs(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString()
	row := &domain.JobRun{
		ID: id, JobID: id, Payload: json.RawMessage(`{"run_id":"` + id + `"}`), CreatedBy: "apikey:" + id, TraceID: id,
		Metadata: map[string]string{"job_id": id},
	}
	stored := *row
	answer := Page[*domain.JobRun]{Data: []*domain.JobRun{row}, NextCursor: new(rowCursor(time.Unix(1, 0), id))}

	sent, ok := publicAnswer(answer).(Page[*domain.JobRun])
	require.True(t, ok)

	run := publicid.Encode(domain.IDPrefixRun, id)
	assert.Equal(t, stored, *row, "a row that a cache keeps is not written")
	assert.Equal(t, run, sent.Data[0].ID)
	assert.Equal(t, publicid.Encode(domain.IDPrefixJob, id), sent.Data[0].JobID)
	assert.Equal(t, "apikey:"+publicid.Encode(domain.IDPrefixAPIKey, id), sent.Data[0].CreatedBy)
	assert.Equal(t, row.Payload, sent.Data[0].Payload)
	assert.Equal(t, row.Metadata, sent.Data[0].Metadata)
	assert.Equal(t, id, sent.Data[0].TraceID)
	require.NotNil(t, sent.NextCursor)
	assert.Equal(t, rowCursor(time.Unix(1, 0), run), *sent.NextCursor)

	read, err := readQueryIDs("cursor", *sent.NextCursor, true)
	require.NoError(t, err)
	assert.Equal(t, *answer.NextCursor, read, "the cursor of an answer is read back as it was")
}

// TestPIPE115_AnApproverIsReadAndWrittenByItsPublicID covers every list of approvers of the API. A key or a role kept by
// its public id matches nobody, so the approval could never be answered.
func TestPIPE115_AnApproverIsReadAndWrittenByItsPublicID(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString()
	public := []string{"user_ana", "role:" + publicid.Encode(domain.IDPrefixRole, id), "apikey:" + publicid.Encode(domain.IDPrefixAPIKey, id)}
	stored := []string{"user_ana", "role:" + id, "apikey:" + id}

	var step struct {
		Steps []pipelineStepRequest `json:"steps"`
	}
	raw := mustJSONBytes(t, map[string]any{"steps": []any{map[string]any{"step_ref": "ok", "approval_approvers": public}}})
	require.NoError(t, decodeJSONBody(raw, reflect.ValueOf(&step).Elem(), unknownRefused, true))
	require.Len(t, step.Steps, 1)
	assert.Equal(t, stored, step.Steps[0].ApprovalApprovers)

	var route ApprovalRouteRequest
	raw = mustJSONBytes(t, map[string]any{"approvers": public, "escalate_to": public})
	require.NoError(t, decodeJSONBody(raw, reflect.ValueOf(&route).Elem(), unknownRefused, true))
	assert.Equal(t, stored, route.Approvers)
	assert.Equal(t, stored, route.EscalateTo)

	asked, ok := publicAnswer(ApprovalResponse{ID: id, Approvers: stored, EscalateTo: stored}).(ApprovalResponse)
	require.True(t, ok)
	assert.Equal(t, public, asked.Approvers)
	assert.Equal(t, public, asked.EscalateTo)
}
