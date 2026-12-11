package coveragecheck

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The banned characters are built from escapes so this file holds none.
const (
	emDash   = "\u2014"
	enDash   = "\u2013"
	rocket   = "\U0001F680"
	checkBox = "\u2611\ufe0f"
	smiley   = "\U0001F600"
)

func TestStyle(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-050 an em dash fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "Fixture.", "Fixture "+emDash+" notes.")
		requireProblem(t, f.check(), RuleStyle, "alpha.md", "an em dash")
	})

	t.Run("TOOL-050 an en dash fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "Fixture.", "Pages 1"+enDash+"2.")
		requireProblem(t, f.check(), RuleStyle, "alpha.md", "an en dash")
	})

	t.Run("TOOL-050 an emoji fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "Fixture.", "Fixture "+rocket+".")
		requireProblem(t, f.check(), RuleStyle, "alpha.md", "the emoji U+1F680")
	})

	t.Run("TOOL-050 a dingbat emoji with a variation selector fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "Fixture.", "Done "+checkBox)
		res := f.check()
		requireProblem(t, res, RuleStyle, "alpha.md", "the emoji U+2611")
		requireProblem(t, res, RuleStyle, "alpha.md", "variation selector")
	})

	t.Run("TOOL-050 the four status marks pass in tables and prose", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "Fixture.", "Marks: "+markCovered+" "+markPartial+" "+markMissing+" "+markNA+".")
		requireNoRule(t, f.check(), RuleStyle)
	})

	t.Run("TOOL-050 the README and conventions are checked too", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "# Coverage matrices", "# Coverage matrices "+smiley)
		f.edit("coverage/conventions.md", "# How", emDash+" How")
		res := f.check()
		requireProblem(t, res, RuleStyle, "README.md:1")
		requireProblem(t, res, RuleStyle, "conventions.md:1", "an em dash")
	})

	t.Run("TOOL-050 one problem per line lists each kind once", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/alpha.md", "Fixture.", emDash+" "+emDash+" "+enDash)
		var found []Problem
		for _, p := range f.check().Problems {
			if p.Rule == RuleStyle {
				found = append(found, p)
			}
		}
		if assert.Len(t, found, 1) {
			assert.Equal(t, 1, strings.Count(found[0].Message, "em dash"))
			assert.Contains(t, found[0].Message, "en dash")
		}
	})

	t.Run("TOOL-050 ordinary punctuation passes", func(t *testing.T) {
		t.Parallel()

		assert.Empty(t, checkStyle("x.md", "It's a - hyphen, an arrow \u2192, a bullet \u00b7, quotes \u201chi\u201d, and x \u00d7 y.\n"))
	})
}
