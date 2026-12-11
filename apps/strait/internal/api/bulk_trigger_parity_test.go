package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A bulk item and a single trigger of one job must give runs that live equally
// long: counted from when the run is due, not from when it was asked for.
func TestTRIG101_BulkItemExpiryFollowsTheSingleTriggerRule(t *testing.T) {
	t.Parallel()

	const defaultTTL = 3600
	due := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	scheduled := `"scheduled_at":"` + due.Format(time.RFC3339) + `"`

	tests := map[string]struct {
		jobTTL int
		fields string
		ttl    time.Duration
	}{
		"server default ttl": {fields: scheduled, ttl: defaultTTL * time.Second},
		"job ttl":            {jobTTL: 600, fields: scheduled, ttl: 10 * time.Minute},
		"item ttl":           {jobTTL: 600, fields: scheduled + `,"ttl_secs":120`, ttl: 2 * time.Minute},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var enqueued *domain.JobRun
			srv := newRunSettingsTestServer(t,
				domain.Job{ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30, RunTTLSecs: tt.jobTTL},
				func(run *domain.JobRun) { enqueued = run })
			srv.config.DefaultRunTTLSecs = defaultTTL

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk",
				`{"items":[{`+tt.fields+`}]}`, "proj-1"))

			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
			require.NotNil(t, enqueued)
			require.NotNil(t, enqueued.ExpiresAt)
			assert.WithinDuration(t, due.Add(tt.ttl), *enqueued.ExpiresAt, time.Second)
		})
	}

	t.Run("an item that runs now counts from now", func(t *testing.T) {
		t.Parallel()
		var enqueued *domain.JobRun
		srv := newRunSettingsTestServer(t,
			domain.Job{ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30},
			func(run *domain.JobRun) { enqueued = run })
		srv.config.DefaultRunTTLSecs = defaultTTL
		w := httptest.NewRecorder()
		before := time.Now()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk",
			`{"items":[{}]}`, "proj-1"))

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.NotNil(t, enqueued)
		assert.WithinDuration(t, before.Add(defaultTTL*time.Second), *enqueued.ExpiresAt, 5*time.Second)
	})
}
