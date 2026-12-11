package coveragecheck

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParse(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-039 a complete matrix has every required section", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		requireNoRule(t, f.check(), RuleSections)
	})

	t.Run("TOOL-039 a missing section is reported by name", func(t *testing.T) {
		t.Parallel()

		for _, req := range requiredSections {
			t.Run(req.name, func(t *testing.T) {
				t.Parallel()

				f := newFixture(t)
				text := f.specs[0].render()
				heading := "\n## " + sectionHeading(req.prefix) + "\n"
				require.Contains(t, text, heading)
				// Renaming the heading removes the section without changing rows.
				f.writeFile("coverage/alpha.md", strings.Replace(text, heading, "\n## Something else\n", 1))
				res := f.check()
				p := requireProblem(t, res, RuleSections, "alpha.md", `missing the "`+req.name+`" section`)
				assert.Equal(t, RuleSections, p.Rule)
			})
		}
	})

	t.Run("TOOL-039 a missing title or updated line is a header problem", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "_Last updated: 2026-12-06 \u00b7 Scope: fixture_\n", "")
		requireProblem(t, f.check(), RuleSections, "alpha.md:1", "missing header")
	})

	t.Run("TOOL-039 an empty matrix table is a problem", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows = nil
		f.write()
		requireProblem(t, f.check(), RuleSections, "beta.md", "the Matrix section has no rows")
	})

	t.Run("TOOL-039 a row with the wrong number of cells names its line", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/beta.md", "| BETA-001 | only |", "| BETA-001 | only | extra |")
		requireProblem(t, f.check(), RuleRowFormat, "beta.md", "cells, want 8")
	})

	t.Run("TOOL-039 a Matrix table split under subheadings parses as one matrix", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		text := f.specs[0].render()
		header := "| ID | Scenario | Conditions | Expected | Phase | v2 | Status | Test |\n|---|---|---|---|---|---|---|---|\n"
		split := strings.Replace(text, "| ALPHA-003 |", "\n### More\n\n"+header+"| ALPHA-003 |", 1)
		f.writeFile("coverage/alpha.md", split)
		res := f.check()
		requireNoRule(t, res, RuleRowFormat)
		assert.Equal(t, 5, res.Rows)
	})

	t.Run("TOOL-039 a table whose first row is not the header is reported", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/beta.md", "| ID | Scenario | Conditions | Expected | Phase | v2 | Status | Test |", "| ID | Name | Conditions | Expected | Phase | v2 | Status | Test |")
		requireProblem(t, f.check(), RuleRowFormat, "beta.md", "header must be")
	})

	t.Run("TOOL-039 headings inside code fences are not sections", func(t *testing.T) {
		t.Parallel()

		m := parseMatrix("x", "x.md", "# X\n\n_Last updated: now_\n\n```\n## Matrix\n```\n\n## Notes\n\ntext\n")
		assert.Nil(t, m.section("matrix"))
		assert.NotNil(t, m.section("notes"))
	})
}

// sectionHeading is the heading text the fixture writes for a section prefix.
func sectionHeading(prefix string) string {
	switch prefix {
	case "unmapped":
		return "Unmapped tests"
	case "open questions":
		return "Open questions"
	default:
		return strings.ToUpper(prefix[:1]) + prefix[1:]
	}
}

func TestParseCites(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cell string
		want []Cite
	}{
		{"plain citation", "internal/a/b_test.go:12 (unit)", []Cite{{Path: "internal/a/b_test.go", Lines: []int{12}, Layer: "unit"}}},
		{"backticks and trailing words", "`internal/a/b_test.go:12` TestX (integration) Gap: less", []Cite{{Path: "internal/a/b_test.go", Lines: []int{12}, Layer: "integration"}}},
		{"two lines of one file", "`internal/a/b_test.go:109`, `:26` (unit)", []Cite{{Path: "internal/a/b_test.go", Lines: []int{109, 26}, Layer: "unit"}}},
		{"planned prefix", "planned: internal/a/new_test.go (unit)", []Cite{{Path: "internal/a/new_test.go", Layer: "unit", Planned: true}}},
		{"planned in the layer group", "`internal/a/new_test.go` (crash, planned)", []Cite{{Path: "internal/a/new_test.go", Layer: "crash", Planned: true}}},
		{"another repository", "`strait-dev/strait-ts: test/cli.test.ts` (sdk, planned)", []Cite{{Path: "test/cli.test.ts", Layer: "sdk", Planned: true, External: true}}},
		{"apps/strait prefix is dropped", "apps/strait/internal/a/b_test.go:3 (unit)", []Cite{{Path: "internal/a/b_test.go", Lines: []int{3}, Layer: "unit"}}},
		{"several locations", "internal/a/b_test.go:1 (unit); internal/c/d_test.go:2 (e2e)", []Cite{
			{Path: "internal/a/b_test.go", Lines: []int{1}, Layer: "unit"},
			{Path: "internal/c/d_test.go", Lines: []int{2}, Layer: "e2e"},
		}},
		{"dash and none cite nothing", "-", nil},
		{"none cites nothing", "none", nil},
	}
	for _, tt := range tests {
		t.Run("TOOL-043 Test cell form: "+tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, parseCites(tt.cell))
		})
	}
}
