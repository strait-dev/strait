package workflows

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
)

// REST-029: a call of a workflow names its run by the public id in the header and in the body, and nothing in it is a
// bare UUID.
func TestCall_REST029_CarriesNoBareUUID(t *testing.T) {
	t.Parallel()
	run := deadlineRun(nil, 1, 1)
	run.RunID, run.WorkflowID, run.VersionID, run.EndpointID = domain.NewIDString(), domain.NewIDString(), domain.NewIDString(), domain.NewIDString()
	db := &lifecycleStore{}
	scope := lifecycleScope(t, run.ProjectID)
	body, err := newLifecycleEngine(t, db).Body(t.Context(), scope, run, DefaultHTTPBudget, DefaultHTTPTimeout)
	require.NoError(t, err)
	secrets, err := db.OpenWorkflowEndpoint(t.Context(), scope, "")
	require.NoError(t, err)
	req, err := NewCallRequest(t.Context(), secrets, body, run, "token", time.Now())
	require.NoError(t, err)

	assert.Empty(t, publicidtest.BareHeaders(req.Header), "headers %v", req.Header)
	assert.Empty(t, publicidtest.Bare(body), "body %s", body)
}
