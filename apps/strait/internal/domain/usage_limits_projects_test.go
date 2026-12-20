package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A limit kept under a key that no project has would start without an error and limit nothing.
func TestUSE127_ProjectLimitsAreNamedByPublicID(t *testing.T) {
	t.Parallel()
	const public = "prj_01ma47ahe7fhfrztc0j3r8me8g"
	stored, err := ParseID(IDPrefixProject, public)
	require.NoError(t, err)

	t.Run("USE-127 the public id limits the project it names", func(t *testing.T) {
		t.Parallel()
		limits, err := ParseUsageLimits(`{"projects":{"` + public + `":{"jobs":7}}}`)
		require.NoError(t, err)
		v, ok := limits.Lookup(stored.String(), UsageLimitKey("jobs"))
		assert.True(t, ok)
		assert.EqualValues(t, 7, v)
		_, ok = limits.Lookup("another", UsageLimitKey("jobs"))
		assert.False(t, ok, "no other project is limited")
	})

	for name, key := range map[string]string{
		"a bare UUID":          stored.String(),
		"a slug":               "p1",
		"an id of a job":       "job_01ma47ahe7fhfrztc0j3r8me8g",
		"an id cut short":      "prj_01ma47ahe7",
		"an id in upper case":  "PRJ_01MA47AHE7FHFRZTC0J3R8ME8G",
		"the id of no project": "prj_00000000000000000000000000",
	} {
		t.Run("USE-127 "+name+" is refused", func(t *testing.T) {
			t.Parallel()
			limits, err := ParseUsageLimits(`{"projects":{"` + key + `":{"jobs":7}}}`)
			assert.Nil(t, limits, "nothing is applied")
			var cfgErr *ConfigError
			require.ErrorAs(t, err, &cfgErr)
			assert.Equal(t, "projects."+key, cfgErr.Field)
			assert.Contains(t, err.Error(), "prj_", "the message says what to write")
		})
	}
}
