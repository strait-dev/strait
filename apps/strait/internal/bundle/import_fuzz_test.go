package bundle

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzTOOL112ImportBundle takes any bundle the import reads through the diff it
// is applied by, and through a second write and read: the plan stays the same.
func FuzzTOOL112ImportBundle(f *testing.F) {
	for _, seed := range []string{
		`version: "2"`,
		"version: \"2\"\nresources:\n  jobs:\n    - slug: a\n      name: A\n",
		"version: \"2\"\nresources:\n  environments:\n    - slug: prod\n      is_standard: true\n",
		"version: \"2\"\nresources:\n  pipelines:\n    - slug: w\n      steps:\n        - step_ref: a\n          depends_on: [a]\n",
		"version: \"2\"\nresources:\n  webhook_subscriptions:\n    - url: https://example.com/h?token=<REDACTED>\n      events: [run.completed, run.completed]\n",
		"version: \"2\"\nresources:\n  jobs:\n    - slug: a\n      payload_schema: {type: [string, 1e5, '1e5', .5, 0x1F, 2026-01-01, ~, yes], <: {}}\n",
		"version: \"2\"\nresources:\n  environments:\n    - {slug: a, parent_slug: b, variables: {A: <REDACTED>, B: x}}\n    - {slug: b, parent_slug: a}\n  workflows:\n    - {slug: w, code_version: v2}\n",
		"version: \"2\"\nresources:\n  jobs: &j\n    - *j\n",
		"version: \"2\"\nexported_at: 10000-01-01T00:00:00Z\n",
		"version: \"2\"\nresources:\n webhook_subscriptions:\n - url:",
		"version: \"2\"\nresources:\n  job_groups: [{slug: g, name: G}]\n  jobs:\n    - {slug: a, group_slug: g, endpoint_url: 'https://e.com/?t=<REDACTED>', has_webhook_secret: true, retry_priority_boost: 0, retry_policy: {retry_on: [timeout, timeout]}}\n",
		"version: \"2\"\nresources:\n  pipelines:\n    - {slug: p, steps: [{step_ref: s, sub_pipeline_slug: q, stage_notifications: {a: <REDACTED>, b: [x]}}]}\n    - {slug: q, steps: [{step_ref: s, sub_pipeline_slug: p, event_notify_url: <REDACTED>}]}\n",
		"a: &a [x, x]\nb: &b [*a, *a]\nversion: \"2\"\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		b, err := UnmarshalYAML(data)
		if err != nil {
			assert.Nil(t, b)
			return
		}
		// Neither may panic on a document nobody checked.
		_ = Check(b)
		current := &Resources{
			Jobs:                 []JobSpec{{Slug: "a", Name: "Old"}},
			WebhookSubscriptions: []WebhookSubscriptionSpec{{URL: "https://example.com/h?token=x"}},
			Workflows:            []WorkflowSpec{{Slug: "w", CodeVersion: "v1"}},
		}
		plan, errPlan := Diff(b, current)

		written, err := MarshalYAML(b)
		require.NoError(t, err)
		if len(written) > maxBundleYAMLSize {
			return
		}
		again, err := UnmarshalYAML(written)
		require.NoError(t, err, "wrote a bundle it cannot read:\n%s", written)
		planAgain, errAgain := Diff(again, current)
		assert.Equal(t, errPlan, errAgain)
		assert.Equal(t, shownEntries(plan), shownEntries(planAgain))
		first, err := Checksum(testKey, "project", plan)
		require.NoError(t, err)
		second, err := Checksum(testKey, "project", planAgain)
		require.NoError(t, err)
		assert.Equal(t, first, second)
	})
}

// shownEntries leaves out the content of each entry, where a missing list and an empty one differ. The
// checksum covers it.
func shownEntries(entries []DiffEntry) []DiffEntry {
	shown := slices.Clone(entries)
	for i := range shown {
		shown[i].content = nil
	}
	return shown
}
