package bundle

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The manifest of a deployment is the bundle it was made with, so one with the old names is still read. The same names
// in the data of a customer are left alone, and no document is written with them.
func TestBUN059_ABundleWithTheOldNamesIsRead(t *testing.T) {
	t.Parallel()
	b, err := UnmarshalYAML([]byte(`version: "2"
resources:
  jobs:
    - {name: Charge, slug: charge, execution_mode: worker, execution_window_cron: "* 9 * * *", tags: {execution_mode: mine}}
  pipelines:
    - name: Order
      slug: order
      steps:
        - {step_ref: charge, job_slug: charge, compensation_job_slug: refund, compensation_timeout_secs: 30, payload: {active: false}}
  webhook_subscriptions:
    - {url: "https://example.com/a", events: [run.failed], active: false}
`))
	require.NoError(t, err)
	job, step := b.Resources.Jobs[0], b.Resources.Pipelines[0].Steps[0]
	assert.Equal(t, "worker", job.ExecutionMode)
	assert.Equal(t, "* 9 * * *", job.ExecutionWindowCron)
	assert.Equal(t, map[string]string{"execution_mode": "mine"}, job.Tags)
	assert.Equal(t, "refund", step.CompensationJobSlug)
	assert.Equal(t, 30, step.CompensationTimeoutSecs)
	assert.JSONEq(t, `{"active":false}`, string(step.Payload))
	assert.False(t, b.Resources.WebhookSubscriptions[0].IsEnabled())

	written, err := MarshalYAML(b)
	require.NoError(t, err)
	for _, name := range []string{"dispatch_mode: worker", "run_window_cron:", "undo_job_slug: refund", "undo_timeout_secs: 30", "enabled: false"} {
		assert.Contains(t, string(written), name)
	}
	assert.NotContains(t, string(written), "compensation")

	_, err = UnmarshalYAML([]byte(`{"version":"2","resources":{"jobs":[{"name":"a","slug":"a","execution_mode":"http","dispatch_mode":"worker"}]}}`))
	require.ErrorContains(t, err, "dispatch_mode")
}
