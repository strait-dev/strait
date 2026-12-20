package workflows

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// branchesOf is the branches of a select with n sleeps, labeled 0 to n-1.
func branchesOf(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf(`"%d":{"ms":5}`, i)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// selectSave is a save that opens one select with the branches.
func selectSave(branches string) *SaveRequest {
	return &SaveRequest{Steps: []StepWrite{
		{Name: "decision", Type: "select", State: StepWaiting, Branches: json.RawMessage(branches)},
	}}
}

// These cases go through checkWaitSave, the check every save of a select passes before it reaches the database.
func TestSelectBranches(t *testing.T) {
	t.Parallel()
	t.Run("WFL-116 a select reads its branches in the order the client wrote them", func(t *testing.T) {
		t.Parallel()
		raw := `{
			"approved": {"event": "order.approved:ord_123", "filter": {"eq": [["amount", "100"]]}, "timeout_ms": 1000},
			"timeout": {"ms": 172800000},
			"refund": {"invoke": {"kind": "job", "slug": "refund"}, "input": {"order_id": "ord_123"}},
			"at": {"until": "2026-12-24T18:00:00.000Z"}
		}`
		require.Nil(t, checkWaitSave(selectSave(raw)))
		branches, err := selectBranches(json.RawMessage(raw), "branches")
		require.Nil(t, err)
		labels, waits := make([]string, len(branches)), make([]store.WorkflowWaitSpec, len(branches))
		for i, b := range branches {
			labels[i] = b.label
			waits[i], err = parseWait("", b.raw, b.label)
			require.Nil(t, err, b.label)
		}
		assert.Equal(t, []string{"approved", "timeout", "refund", "at"}, labels)
		assert.Equal(t, "order.approved:ord_123", waits[0].EventKey)
		assert.Equal(t, time.Second, waits[0].Timeout)
		assert.Equal(t, 48*time.Hour, waits[1].Sleep)
		assert.Equal(t, "refund", waits[2].Invoke.Slug)
		assert.Zero(t, waits[2].Invoke.TimeoutMs, "a child without a timeout has no due time")
		assert.Equal(t, time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC), *waits[3].Until)
	})

	t.Run("a select has at most 1,000 branches in any project", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, checkWaitSave(selectSave(branchesOf(MaxSelectBranches))))
		err := checkWaitSave(selectSave(branchesOf(MaxSelectBranches + 1)))
		require.NotNil(t, err)
		assert.Equal(t, "steps[0].branches", err.Field)
		assert.Contains(t, err.Message, "1 to 1000 branches")
	})

	for name, c := range map[string]struct{ branches, field string }{
		"WFL-125 zero branches":                 {`{}`, ""},
		"WFL-125 two branches with one name":    {`{"a":{"ms":1},"a":{"ms":2}}`, ""},
		"not an object":                         {`[{"ms":1}]`, ""},
		"a label that is no name":               {`{"":{"ms":1}}`, ""},
		"a wait of two kinds":                   {`{"a":{"ms":1,"event":"x"}}`, ".a"},
		"a wait of no kind":                     {`{"a":{"timeout_ms":5}}`, ".a"},
		"a filter without an event":             {`{"a":{"ms":1,"filter":{}}}`, ".a"},
		"an input without an invoke":            {`{"a":{"event":"x","input":1}}`, ".a"},
		"an input and its reference":            {`{"a":{"invoke":{"kind":"job","slug":"j"},"input":1,"input_ref":{"key":"k","size":1,"sha256":"00"}}}`, ".a.input_ref"},
		"a timeout of a sleep":                  {`{"a":{"ms":1,"timeout_ms":5}}`, ".a"},
		"a negative sleep":                      {`{"a":{"ms":-1}}`, ".a.ms"},
		"a timeout of 0":                        {`{"a":{"event":"x","timeout_ms":0}}`, ".a.timeout_ms"},
		"a time that is no time":                {`{"a":{"until":"tomorrow"}}`, ".a"},
		"an event key with a control character": {`{"a":{"event":"x\u0007"}}`, ".a.event"},
		"an invoke of something else":           {`{"a":{"invoke":{"kind":"agent","slug":"j"}}}`, ".a.invoke.kind"},
		"an invoke without a slug":              {`{"a":{"invoke":{"kind":"job","slug":""}}}`, ".a.invoke.slug"},
	} {
		t.Run(name+" is refused", func(t *testing.T) {
			t.Parallel()
			err := checkWaitSave(selectSave(c.branches))
			require.NotNil(t, err)
			assert.Equal(t, CodeBadRequest, err.Code)
			assert.Equal(t, "steps[0].branches"+c.field, err.Field)
		})
	}

	t.Run("a branch that sleeps more than 30 days is accepted, to be saved as a failed step", func(t *testing.T) {
		t.Parallel()
		require.Nil(t, checkWaitSave(selectSave(`{"a":{"ms":2592000001}}`)))
		spec, err := parseWait("", json.RawMessage(`{"ms":2592000001}`), "a")
		require.Nil(t, err)
		assert.True(t, spec.TooLong)
	})

	t.Run("a select opens with its branches only", func(t *testing.T) {
		t.Parallel()
		require.Nil(t, checkWaitSave(selectSave(branchesOf(2))))
		for name, change := range map[string]func(*StepWrite){
			"completed":      func(s *StepWrite) { s.State = StepCompleted },
			"with a winner":  func(s *StepWrite) { s.DecidedBy = "0" },
			"with a result":  func(s *StepWrite) { s.Result = []byte(`1`) },
			"with a wait":    func(s *StepWrite) { s.Wait = []byte(`{"ms":1}`) },
			"of no branches": func(s *StepWrite) { s.Branches = nil },
			"not a select":   func(s *StepWrite) { s.Type = "race" },
		} {
			req := selectSave(branchesOf(2))
			change(&req.Steps[0])
			if err := checkWaitSave(req); assert.NotNil(t, err, name) {
				assert.Equal(t, CodeBadRequest, err.Code, name)
			}
		}
	})
}
