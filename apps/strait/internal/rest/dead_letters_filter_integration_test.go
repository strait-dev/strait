//go:build integration

package rest

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestREST127_DeadLettersAreFiltered(t *testing.T) {
	a := newAreaRoutes(t)
	key := a.key(t, a.project, "", "*")
	old := time.Now().Add(-48 * time.Hour)
	deadLetter := func(run string, reason domain.FailureReason, created time.Time) string {
		a.exec(t, `UPDATE runs SET state = 'dead_letter', failure_reason = $2, finished_at = now(), created_at = $3 WHERE id = $1`, run, reason, created)
		return public(domain.IDPrefixRun, run)
	}
	failed := deadLetter(a.run(t, domain.RunKindJob), domain.FailureReasonJobError, time.Now())
	late := deadLetter(a.run(t, domain.RunKindJob), domain.FailureReasonCrash, old)
	workflow := deadLetter(a.run(t, domain.RunKindWorkflow), domain.FailureReasonJobError, old.Add(-time.Hour))

	yesterday := url.QueryEscape(time.Now().Add(-24 * time.Hour).Format(time.RFC3339))
	for query, want := range map[string][]string{
		"":              {failed, late, workflow},
		"kind=workflow": {workflow},
		"target_id=" + public(domain.IDPrefixJob, a.job.ID):                 {failed, late},
		"failure_reason=" + string(domain.FailureReasonJobError):            {failed, workflow},
		"failure_reason=" + string(domain.FailureReasonCrash) + "&kind=job": {late},
		"from=" + yesterday: {failed},
		"to=" + yesterday:   {late, workflow},
		"masked=true":       {},
	} {
		page := answered[Page[RunSummary]](t, a.bearer(http.MethodGet, "/v2/dead-letters?"+query, key, ""), http.StatusOK)
		ids := []string{}
		for _, run := range page.Data {
			ids = append(ids, run.ID)
		}
		assert.Equal(t, want, ids, query)
	}
	first := answered[Page[RunSummary]](t, a.bearer(http.MethodGet, "/v2/dead-letters?kind=job&limit=1", key, ""), http.StatusOK)
	require.True(t, first.HasMore)
	next := answered[Page[RunSummary]](t, a.bearer(http.MethodGet, "/v2/dead-letters?kind=job&limit=1&cursor="+*first.NextCursor, key, ""), http.StatusOK)
	require.Len(t, next.Data, 1)
	assert.Equal(t, late, next.Data[0].ID)
	assert.False(t, next.HasMore)

	for _, query := range []string{"kind=agent", "failure_reason=bad", "from=soon", "to=soon", "target_id=nope"} {
		assert.Equal(t, http.StatusBadRequest, a.bearer(http.MethodGet, "/v2/dead-letters?"+query, key, "").Code, query)
	}
}
