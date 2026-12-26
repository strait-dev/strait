package coveragecheck

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRedactedOutput(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-152 -redact prints the rule, row ID and place and no matrix text", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		alpha := f.spec("alpha")
		alpha.Rows = append(alpha.Rows,
			rowSpec{
				ID: "ALPHA-901", Scenario: "secret scenario", Expected: "secret expectation", Phase: "SECRETPHASE", V2: "new",
				Mark: markMissing, Note: "secret note", Test: "none",
			},
			rowSpec{
				ID: "a secret in the ID cell", Scenario: "s", Expected: "ok", Phase: "P4", V2: "new",
				Mark: markMissing, Note: "n", Test: "none",
			},
		)
		f.write()

		code, plain, _ := runCLI(t, "-coverage", f.coverage, "-src", f.src, "-max", "0")
		assert.Equal(t, 1, code)
		assert.Contains(t, plain, "SECRETPHASE", "the fixture must have a message that quotes a cell")

		code, out, _ := runCLI(t, "-coverage", f.coverage, "-src", f.src, "-max", "0", "-redact")
		assert.Equal(t, 1, code)
		assert.Regexp(t, `(?m)^alpha\.md:\d+ \[phase\] ALPHA-901$`, out)
		assert.Regexp(t, `(?m)^alpha\.md:\d+ \[[a-z-]+\]$`, out, "a row without a well formed ID names its place only")
		assert.NotContains(t, out, "SECRET")
		assert.NotContains(t, out, "secret")
		assert.NotContains(t, out, f.coverage)
		assert.Contains(t, out, "coveragecheck: FAIL")
	})
}
