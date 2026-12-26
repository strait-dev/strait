package workflows

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestBranchPaths(t *testing.T) {
	t.Parallel()
	t.Run("a name or a label keeps %, / and : apart from the path", func(t *testing.T) {
		t.Parallel()
		for text, want := range map[string]string{
			"plain": "plain", "a/b": "a%2Fb", "a:b": "a%3Ab", "100%": "100%25", "%2F": "%252F", "€ /:%": "€ %2F%3A%25",
		} {
			assert.Equal(t, want, EscapeBranchPart(text), text)
			assert.Equal(t, text, UnescapeBranchPart(want), want)
			assert.NoError(t, checkBranch(ChildBranch("", text, 0, text)), text)
		}
	})

	t.Run("WFL-137 a nested branch names every group around it, with its own counter", func(t *testing.T) {
		t.Parallel()
		outer := ChildBranch("", "pages", 0, "3")
		inner := ChildBranch(outer, "a/b", 2, "key:1")
		assert.Equal(t, "pages:0:3/a%2Fb:2:key%3A1", inner)

		groups, err := BranchGroups(inner)
		require.NoError(t, err)
		assert.Equal(t, []BranchGroup{
			{Parent: "", Name: "pages", Counter: 0, Label: "3"},
			{Parent: "pages:0:3", Name: "a/b", Counter: 2, Label: "key:1"},
		}, groups)
		assert.Equal(t, domain.StepKey("pages:0:3", "a/b", 2), groups[1].Key(), "the row that decides the inner group")

		none, err := BranchGroups("")
		require.NoError(t, err)
		assert.Empty(t, none)
		for _, bad := range []string{"pages", "pages:x:1", "pages:01:1", "a:0:b/", strings.Repeat("g:0:l/", 400) + "g:0:l"} {
			_, err := BranchGroups(bad)
			assert.Error(t, err, bad)
		}
	})
}

func TestDecisionRows(t *testing.T) {
	t.Parallel()
	failed := func(kind, by string) StepWrite {
		return StepWrite{Name: "g", Type: kind, State: StepFailed, DecidedBy: by, Error: &StepError{Message: "boom"}}
	}
	cases := []struct {
		name string
		step StepWrite
		code string
	}{
		{"WFL-140 the winner of a race", StepWrite{Name: "fastest", Type: "race", State: StepCompleted, DecidedBy: "eu", Result: []byte(`7`)}, ""},
		{"WFL-141 a failure that won a race", failed("race", "us"), ""},
		{"WFL-133 the failure of a failFast all", failed("all", "3"), ""},
		{"a race without its winner", StepWrite{Name: "fastest", Type: "race", State: StepCompleted}, CodeBadRequest},
		{"an all without the branch that failed", failed("all", ""), CodeBadRequest},
		{"WFL-134 an all that succeeded has no row", StepWrite{Name: "g", Type: "all", State: StepCompleted, DecidedBy: "1"}, CodeBadRequest},
		{"a run that names a winner", StepWrite{Name: "charge", Type: "run", State: StepCompleted, DecidedBy: "eu"}, CodeBadRequest},
		{"a winner that is no name", StepWrite{Name: "fastest", Type: "race", State: StepCompleted, DecidedBy: "a\nb"}, CodeBadRequest},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			err := checkSave(&SaveRequest{Steps: []StepWrite{c.step}})
			if c.code == "" {
				assert.Nil(t, err)
				return
			}
			require.NotNil(t, err)
			assert.Equal(t, c.code, err.Code)
		})
	}

	t.Run("the row that decides a group is not tried again", func(t *testing.T) {
		t.Parallel()
		step := failed("race", "us")
		step.Retry = []byte(`{"max_attempts":3}`)
		err := checkBranchStep(&step, "steps[0]")
		require.NotNil(t, err)
		assert.Equal(t, "steps[0].retry", err.Field)
	})

	t.Run("Strait decides a select, and the client names no winner", func(t *testing.T) {
		t.Parallel()
		step := StepWrite{Name: "decision", Type: "select", State: StepWaiting, DecidedBy: "approved"}
		err := checkBranchStep(&step, "steps[0]")
		require.NotNil(t, err)
		assert.Equal(t, "steps[0].decided_by", err.Field)
	})
}
