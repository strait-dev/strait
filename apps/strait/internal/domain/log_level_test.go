package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParseLogLevel(t *testing.T) {
	t.Parallel()

	for given, want := range map[string]string{"debug": "debug", "INFO": "info", "Warn": "warn", "eRRoR": "error"} {
		got, ok := ParseLogLevel(given)
		assert.True(t, ok, "EVT-188 %q is a level", given)
		assert.Equal(t, want, got)
	}
	for _, given := range []string{"", "warning", "fatal", " info", "info "} {
		_, ok := ParseLogLevel(given)
		assert.False(t, ok, "EVT-188 %q is not a level", given)
	}
}

func TestLogLevelSpellings(t *testing.T) {
	t.Parallel()

	assert.ElementsMatch(t, []string{"warn", "warning"}, LogLevelSpellings("WARN"), "EVT-190 a warn filter matches warning entries")
	assert.ElementsMatch(t, []string{"error", "err"}, LogLevelSpellings("error"))
	assert.ElementsMatch(t, []string{"info", "information", "informational"}, LogLevelSpellings("info"))
	assert.Equal(t, []string{"debug"}, LogLevelSpellings("debug"))
	assert.Equal(t, []string{"verbose"}, LogLevelSpellings("Verbose"), "a stored name Strait does not know still matches itself")
}

func TestLogLevelsReturnsACopy(t *testing.T) {
	t.Parallel()

	levels := LogLevels()
	levels[0] = "changed"
	assert.Equal(t, []string{"debug", "info", "warn", "error"}, LogLevels())
}
