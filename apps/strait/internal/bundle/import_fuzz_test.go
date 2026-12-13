package bundle

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzTOOL112ImportBundle takes any bundle the import reads through the diff it
// is applied by, and through a second write and read: the plan stays the same.
func FuzzTOOL112ImportBundle(f *testing.F) {
	for _, seed := range []string{
		`version: "1"`,
		"version: \"1\"\nresources:\n  jobs:\n    - slug: a\n      name: A\n",
		"version: \"1\"\nresources:\n  environments:\n    - slug: prod\n      is_standard: true\n",
		"version: \"1\"\nresources:\n  workflows:\n    - slug: w\n      steps:\n        - step_ref: a\n          depends_on: [a]\n",
		"version: \"1\"\nresources:\n  webhook_subscriptions:\n    - webhook_url: https://example.com/h?token=x\n      event_types: [run.completed, run.completed]\n",
		"version: \"1\"\nresources:\n  jobs: &j\n    - *j\n",
		"version: \"1\"\nexported_at: 10000-01-01T00:00:00Z\n",
		"a: &a [x, x]\nb: &b [*a, *a]\nversion: \"1\"\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		b, err := UnmarshalYAML(data)
		if err != nil {
			assert.Nil(t, b)
			return
		}
		plan := ComputeDiff(b, map[string]bool{"a": true}, nil, nil)

		written, err := MarshalYAML(b)
		require.NoError(t, err)
		if len(written) > maxBundleYAMLSize {
			return
		}
		again, err := UnmarshalYAML(written)
		require.NoError(t, err, "wrote a bundle it cannot read:\n%s", written)
		assert.Equal(t, plan, ComputeDiff(again, map[string]bool{"a": true}, nil, nil))
	})
}
