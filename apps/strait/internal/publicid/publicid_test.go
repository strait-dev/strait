package publicid

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func public(t *testing.T, prefix domain.IDPrefix, id string) string {
	t.Helper()
	encoded, err := domain.EncodeID(prefix, uuid.MustParse(id))
	require.NoError(t, err)
	return encoded
}

// REST-029: an id Strait sends is the id a request takes. What has no public form is sent as it is.
func TestEncode_REST029_LeavesWhatHasNoPublicForm(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString()
	encoded := Encode(domain.IDPrefixRun, id)
	read, err := domain.ParseID(domain.IDPrefixRun, encoded)
	require.NoError(t, err)
	assert.Equal(t, id, read.String())
	assert.Equal(t, encoded, Encode(domain.IDPrefixRun, encoded), "a second pass changes nothing")
	assert.Equal(t, id, UUID(encoded))
	assert.Equal(t, "worker-1", UUID("worker-1"))
	for _, kept := range []string{"", "org_2abc", "worker-1", uuid.NewString(), "{" + id[:34] + "}"} {
		assert.Equal(t, kept, Encode(domain.IDPrefixRun, kept))
	}
}

// REST-029: the ids of a message become public and every other byte stays, a customer's value with ids of its own
// among them.
func TestObject_REST029_ChangesOnlyTheIDsOfStrait(t *testing.T) {
	t.Parallel()
	run, job, version := domain.NewIDString(), domain.NewIDString(), domain.NewIDString()
	theirs := `{"run_id": "` + run + `", "target": {"id":"` + job + `"}, "n": 1.50}`
	message := `{ "zeta":1, "run_id" : "` + run + `", "job_id":"` + job + `","result": ` + theirs +
		`,"target":{"id":"` + job + `","kind":"job","version_id":"` + version + `"},"parent_run_id":null}`
	want := strings.Replace(message, `"run_id" : "`+run, `"run_id" : "`+public(t, domain.IDPrefixRun, run), 1)
	want = strings.Replace(want, `"job_id":"`+job, `"job_id":"`+public(t, domain.IDPrefixJob, job), 1)
	want = strings.Replace(want, `"id":"`+job+`","kind"`, `"id":"`+public(t, domain.IDPrefixJob, job)+`","kind"`, 1)
	want = strings.Replace(want, version, public(t, domain.IDPrefixJobVersion, version), 1)

	got := Object([]byte(message))
	assert.Equal(t, want, string(got))
	assert.Equal(t, want, string(Object(got)), "a second pass changes nothing")
}

// REST-029: the definition and the version of a run get the prefix of what the run is of.
func TestObject_REST029_KindChoosesThePrefix(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString()
	for _, tc := range []struct {
		name, message   string
		target, version domain.IDPrefix
	}{
		{"job", `{"job_id":"%","version_id":"%","kind":"job"}`, domain.IDPrefixJob, domain.IDPrefixJobVersion},
		{"no kind", `{"job_id":"%","version_id":"%"}`, domain.IDPrefixJob, domain.IDPrefixJobVersion},
		{"pipeline", `{"job_id":"%","version_id":"%","kind":"pipeline"}`, domain.IDPrefixPipeline, domain.IDPrefixPipelineVersion},
		{"workflow", `{"job_id":"%","version_id":"%","kind":"workflow"}`, domain.IDPrefixWorkflow, domain.IDPrefixWorkflowVersion},
		{"workflow by its id", `{"job_id":"%","version_id":"%","workflow_id":"%"}`, domain.IDPrefixWorkflow, domain.IDPrefixWorkflowVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got map[string]string
			require.NoError(t, json.Unmarshal(Object([]byte(strings.ReplaceAll(tc.message, "%", id))), &got))
			assert.Equal(t, public(t, tc.target, id), got["job_id"])
			assert.Equal(t, public(t, tc.version, id), got["version_id"])
		})
	}
}

// REST-029: an organization keeps the id of the sign-in service, also when that id is a UUID.
func TestObject_REST029_LeavesTheIDOfAnOrganization(t *testing.T) {
	t.Parallel()
	run := domain.NewIDString()
	for _, organization := range []string{domain.NewIDString(), "org_acme"} {
		got := Object([]byte(`{"org_id":"` + organization + `","run_id":"` + run + `"}`))
		assert.JSONEq(t, `{"org_id":"`+organization+`","run_id":"`+public(t, domain.IDPrefixRun, run)+`"}`, string(got))
	}
}

// Bytes that are no JSON object have no fields, and are sent as they are.
func TestObject_LeavesWhatIsNoObject(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString()
	for _, message := range []string{"", "null", `"` + id + `"`, `["` + id + `"]`, `{"run_id":"` + id + `"`, `{"run_id"`, "{}"} {
		assert.Equal(t, message, string(Object([]byte(message))))
	}
}

func FuzzObject(f *testing.F) {
	id := domain.NewIDString()
	f.Add([]byte(`{"run_id":"` + id + `","target":{"id":"` + id + `"},"result":[1]}`))
	f.Add([]byte(`{"a":1e5 , "b":"\u0041"} x`))
	f.Fuzz(func(t *testing.T, message []byte) {
		got := Object(message)
		if json.Valid(message) {
			assert.True(t, json.Valid(got))
		}
		assert.Equal(t, string(got), string(Object(got)))
	})
}
