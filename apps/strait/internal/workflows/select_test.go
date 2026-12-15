package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// branchesOf is the branches of a select with n sleeps, labeled 0 to n-1.
func branchesOf(n int) json.RawMessage {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf(`"%d":{"ms":5}`, i)
	}
	return json.RawMessage("{" + strings.Join(parts, ",") + "}")
}

func TestSelectBranches(t *testing.T) {
	t.Parallel()
	t.Run("WFL-116 a select reads its branches in the order the client wrote them", func(t *testing.T) {
		t.Parallel()
		branches, err := ParseSelectBranches(json.RawMessage(`{
			"approved": {"event": "order.approved:ord_123", "filter": {"eq": [["amount", "100"]]}, "timeout_ms": 1000},
			"timeout": {"ms": 172800000},
			"refund": {"invoke": {"kind": "job", "slug": "refund"}, "input": {"order_id": "ord_123"}},
			"at": {"until": "2026-12-24T18:00:00.000Z"}
		}`), 0)
		require.NoError(t, err)
		labels := make([]string, len(branches))
		for i, b := range branches {
			labels[i] = b.Label
		}
		assert.Equal(t, []string{"approved", "timeout", "refund", "at"}, labels)
		assert.Equal(t, "order.approved:ord_123", *branches[0].Wait.Event)
		assert.Equal(t, "refund", branches[2].Wait.Invoke.Slug)

		opened := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
		due, ok := branches[1].Wait.Due(opened)
		assert.True(t, ok)
		assert.Equal(t, opened.Add(48*time.Hour), due)
		due, ok = branches[0].Wait.Due(opened)
		assert.True(t, ok, "an event with a timeout is due at its timeout")
		assert.Equal(t, opened.Add(time.Second), due)
		_, ok = branches[2].Wait.Due(opened)
		assert.False(t, ok, "a child without a timeout has no due time")
		due, ok = branches[3].Wait.Due(opened)
		assert.True(t, ok)
		assert.Equal(t, time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC), due)
	})

	t.Run("a select has at most the limit of branches, 200 unless the project says otherwise", func(t *testing.T) {
		t.Parallel()
		branches, err := ParseSelectBranches(branchesOf(DefaultMaxBranches), 0)
		require.NoError(t, err)
		assert.Len(t, branches, DefaultMaxBranches)
		_, err = ParseSelectBranches(branchesOf(DefaultMaxBranches+1), 0)
		require.ErrorContains(t, err, "at most 200 branches")
		_, err = ParseSelectBranches(branchesOf(11), 10)
		require.ErrorContains(t, err, "at most 10 branches")
	})

	for name, raw := range map[string]string{
		"WFL-125 zero branches":                 `{}`,
		"WFL-125 two branches with one name":    `{"a":{"ms":1},"a":{"ms":2}}`,
		"not an object":                         `[{"ms":1}]`,
		"a label that is no name":               `{"":{"ms":1}}`,
		"a wait of two kinds":                   `{"a":{"ms":1,"event":"x"}}`,
		"a wait of no kind":                     `{"a":{"timeout_ms":5}}`,
		"a filter without an event":             `{"a":{"ms":1,"filter":{}}}`,
		"an input without an invoke":            `{"a":{"event":"x","input":1}}`,
		"an input and its reference":            `{"a":{"invoke":{"kind":"job","slug":"j"},"input":1,"input_ref":{"key":"k","size":1,"sha256":"00"}}}`,
		"a timeout of a sleep":                  `{"a":{"ms":1,"timeout_ms":5}}`,
		"a sleep of more than 30 days":          `{"a":{"ms":2592000001}}`,
		"a negative sleep":                      `{"a":{"ms":-1}}`,
		"a timeout of 0":                        `{"a":{"event":"x","timeout_ms":0}}`,
		"a time that is not to the millisecond": `{"a":{"until":"2026-12-24T18:00:00Z"}}`,
		"an event key with a control character": `{"a":{"event":"x\u0007"}}`,
		"an invoke of something else":           `{"a":{"invoke":{"kind":"agent","slug":"j"}}}`,
		"an invoke without a slug":              `{"a":{"invoke":{"kind":"job","slug":""}}}`,
		"two objects":                           `{"a":{"ms":1}}{"b":{"ms":1}}`,
	} {
		t.Run(name+" is refused", func(t *testing.T) {
			t.Parallel()
			_, err := ParseSelectBranches(json.RawMessage(raw), 0)
			assert.Error(t, err)
		})
	}

	t.Run("a select opens waiting, with its branches only", func(t *testing.T) {
		t.Parallel()
		open := StepWrite{Name: "decision", Type: "select", State: StepWaiting, Branches: branchesOf(2)}
		branches, err := CheckSelectStep(&open, "steps[0]", 0)
		require.Nil(t, err)
		assert.Len(t, branches, 2)

		for name, step := range map[string]StepWrite{
			"completed":      {Name: "decision", Type: "select", State: StepCompleted, Branches: branchesOf(2)},
			"with a winner":  {Name: "decision", Type: "select", State: StepWaiting, Branches: branchesOf(2), DecidedBy: "0"},
			"with a result":  {Name: "decision", Type: "select", State: StepWaiting, Branches: branchesOf(2), Result: []byte(`1`)},
			"with a wait":    {Name: "decision", Type: "select", State: StepWaiting, Branches: branchesOf(2), Wait: []byte(`{"ms":1}`)},
			"of no branches": {Name: "decision", Type: "select", State: StepWaiting},
			"not a select":   {Name: "decision", Type: "race", State: StepWaiting, Branches: branchesOf(2)},
		} {
			_, err := CheckSelectStep(&step, "steps[0]", 0)
			if assert.NotNil(t, err, name) {
				assert.Equal(t, CodeBadRequest, err.Code, name)
			}
		}
	})
}

type fakeSelectStore struct {
	decided bool
	err     error
	got     []store.WorkflowSelectDecision
}

func (f *fakeSelectStore) DecideWorkflowSelect(_ context.Context, _ string, d store.WorkflowSelectDecision) (bool, error) {
	f.got = append(f.got, d)
	return f.decided, f.err
}

func TestDecideSelect(t *testing.T) {
	t.Parallel()
	t.Run("WFL-126 a decision that comes after the winner is reported as such", func(t *testing.T) {
		t.Parallel()
		db := &fakeSelectStore{}
		decided, err := DecideSelect(t.Context(), db, "run", store.WorkflowSelectDecision{Label: "approved", State: StepCompleted})
		require.NoError(t, err)
		assert.False(t, decided)
		assert.Len(t, db.got, 1)
	})

	t.Run("a label that is no name never reaches the database", func(t *testing.T) {
		t.Parallel()
		db := &fakeSelectStore{decided: true}
		_, err := DecideSelect(t.Context(), db, "run", store.WorkflowSelectDecision{Label: "", State: StepCompleted})
		require.Error(t, err)
		assert.Empty(t, db.got)
	})

	t.Run("an error of the database is the caller's", func(t *testing.T) {
		t.Parallel()
		boom := errors.New("boom")
		_, err := DecideSelect(t.Context(), &fakeSelectStore{err: boom}, "run", store.WorkflowSelectDecision{Label: "a", State: StepCompleted})
		require.ErrorIs(t, err, boom)
	})
}
