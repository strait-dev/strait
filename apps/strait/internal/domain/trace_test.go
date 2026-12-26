package domain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOBS011_TraceIDRefusesWhatIsNotATraceparent(t *testing.T) {
	t.Parallel()
	const trace, span = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	valid := "00-" + trace + "-" + span + "-01"
	assert.Equal(t, trace, TraceID(valid))
	assert.Equal(t, trace, RunTraceID(map[string]string{RunMetadataTraceParent: valid}))
	assert.Empty(t, RunTraceID(nil))
	for name, text := range map[string]string{
		"empty":         "",
		"garbage":       "garbage",
		"garbage of 55": strings.Repeat("x", 55),
		"zero trace":    "00-" + strings.Repeat("0", 32) + "-" + span + "-01",
		"zero span":     "00-" + trace + "-" + strings.Repeat("0", 16) + "-01",
		"upper case":    "00-" + strings.ToUpper(trace) + "-" + span + "-01",
		"extra":         valid + "-x",
		"short":         valid[:54],
		"version":       "01" + valid[2:],
		"flags":         valid[:53] + "zz",
		"unknown flag":  valid[:53] + "10",
		"flag four":     valid[:53] + "04",
		"dashes":        strings.ReplaceAll(valid, "-", "_"),
	} {
		assert.Empty(t, TraceID(text), name)
	}
}
