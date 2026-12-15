package approvals

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/store"
	"strait/internal/testutil"
)

func waitingCase(change func(*store.ApprovalCase)) *store.ApprovalCase {
	c := &store.ApprovalCase{Eligible: true, Approval: Approval{ID: "a", ActionID: "act", State: StatePending, RequestedBy: "asker", OnBehalfOf: "customer"}}
	change(c)
	return c
}

func TestRule(t *testing.T) {
	t.Parallel()
	person := access.Actor{Kind: access.KindUser, ID: "ana"}
	approve := Answer{Verdict: VerdictApprove, ReasonCode: ReasonAsRequested}
	reject := Answer{Verdict: VerdictReject, ReasonCode: ReasonTooRisky}

	tests := map[string]struct {
		change func(*store.ApprovalCase)
		actor  access.Actor
		answer Answer
		want   error
	}{
		"APPR-014 an approver approves":                   {func(*store.ApprovalCase) {}, person, approve, nil},
		"APPR-015 an approver rejects":                    {func(*store.ApprovalCase) {}, person, reject, nil},
		"APPR-017 no reason code":                         {func(*store.ApprovalCase) {}, person, Answer{Verdict: VerdictApprove}, ErrUnknownReasonCode},
		"APPR-018 an unknown reason code":                 {func(*store.ApprovalCase) {}, person, Answer{Verdict: VerdictApprove, ReasonCode: "because"}, ErrUnknownReasonCode},
		"APPR-018 a reject code on an approve":            {func(*store.ApprovalCase) {}, person, Answer{Verdict: VerdictApprove, ReasonCode: ReasonTooRisky}, ErrUnknownReasonCode},
		"APPR-018 a system code":                          {func(*store.ApprovalCase) {}, person, Answer{Verdict: VerdictReject, ReasonCode: ReasonTimedOut}, ErrUnknownReasonCode},
		"APPR-018 a project code":                         {func(c *store.ApprovalCase) { c.ReasonCodes = []string{"mine"} }, person, Answer{Verdict: VerdictApprove, ReasonCode: "mine"}, nil},
		"APPR-019 not an approver":                        {func(c *store.ApprovalCase) { c.Eligible = false }, person, approve, ErrNotApprover},
		"APPR-019 not an approver of a decided one":       {func(c *store.ApprovalCase) { c.Eligible, c.Approval.State = false, StateApproved }, person, approve, ErrNotApprover},
		"APPR-024 the person who asked approves":          {func(*store.ApprovalCase) {}, access.Actor{Kind: access.KindUser, ID: "asker"}, approve, ErrNotApprover},
		"APPR-024 the person the run acts for approves":   {func(*store.ApprovalCase) {}, access.Actor{Kind: access.KindUser, ID: "customer"}, approve, ErrNotApprover},
		"APPR-024 the person who asked rejects":           {func(*store.ApprovalCase) {}, access.Actor{Kind: access.KindUser, ID: "asker"}, reject, nil},
		"APPR-024 the project allows it":                  {func(c *store.ApprovalCase) { c.AllowSelfApproval = true }, access.Actor{Kind: access.KindUser, ID: "asker"}, approve, nil},
		"APPR-025 a key approves a held action":           {func(*store.ApprovalCase) {}, access.Actor{Kind: access.KindAPIKey, ID: "apikey:1"}, approve, ErrNotApprover},
		"APPR-025 a machine approves a held action":       {func(*store.ApprovalCase) {}, access.Actor{Kind: access.KindMachine, ID: "oidc:1"}, approve, ErrNotApprover},
		"APPR-025 the management secret approves one":     {func(*store.ApprovalCase) {}, access.Actor{Kind: access.KindInternal, ID: "ops"}, approve, ErrNotApprover},
		"APPR-025 a key approves a pipeline step":         {func(c *store.ApprovalCase) { c.Approval.ActionID, c.Approval.StepRunID = "", "s" }, access.Actor{Kind: access.KindAPIKey, ID: "apikey:1"}, approve, nil},
		"APPR-040 after the expiry":                       {func(c *store.ApprovalCase) { c.Approval.State = StateExpired }, person, approve, ErrExpired},
		"APPR-040 after the time, before the timer fired": {func(c *store.ApprovalCase) { c.Lapsed = true }, person, approve, ErrExpired},
		"APPR-047 after the run ended":                    {func(c *store.ApprovalCase) { c.Approval.State = StateCanceled }, person, approve, ErrAlreadyDecided},
		"APPR-014 after another person answered": {func(c *store.ApprovalCase) {
			c.Approval.State, c.Decision = StateRejected, &Decision{ActorID: "bo", Decision: "reject"}
		}, person, reject, ErrAlreadyDecided},
		"APPR-082 edit then approve has nothing to edit": {func(*store.ApprovalCase) {}, person, Answer{Verdict: VerdictEditThenApprove, ReasonCode: ReasonAsRequested}, ErrInvalidEdit},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repeated, err := rule(waitingCase(test.change), test.actor, test.answer)
			assert.False(t, repeated)
			if test.want == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, test.want)
		})
	}

	t.Run("APPR-019 the refusal reads like a missing approval", func(t *testing.T) {
		t.Parallel()
		_, err := rule(waitingCase(func(c *store.ApprovalCase) { c.Eligible = false }), person, approve)
		require.EqualError(t, err, ErrApprovalNotFound.Error())
		require.ErrorIs(t, err, ErrApprovalNotFound)
	})

	t.Run("APPR-031 a repeat is the first answer", func(t *testing.T) {
		t.Parallel()
		decided := func(c *store.ApprovalCase) {
			c.Approval.State, c.Decision = StateApproved, &Decision{ActorID: "ana", Decision: "approve", IdempotencyKey: "k"}
			c.Eligible = false
		}
		for _, answer := range []Answer{approve, {Verdict: VerdictReject, IdempotencyKey: "k"}} {
			repeated, err := rule(waitingCase(decided), person, answer)
			require.NoError(t, err)
			assert.True(t, repeated)
		}
		repeated, err := rule(waitingCase(decided), access.Actor{Kind: access.KindUser, ID: "bo"}, Answer{Verdict: VerdictApprove, IdempotencyKey: "k"})
		require.ErrorIs(t, err, ErrNotApprover, "another person's key is nobody else's answer")
		assert.False(t, repeated)
	})
}

// noRuns fails the test when a decision gets as far as a transaction.
type noRuns struct{ t *testing.T }

func (r noRuns) InTx(context.Context, func(context.Context, Tx) error) error {
	r.t.Error("a refused answer opened a transaction")
	return errors.New("no transactions here")
}

// The queries have no database, so an answer that read anything would panic.
func TestRefusedBeforeAnyRead(t *testing.T) {
	t.Parallel()
	project := testutil.ID("project")
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	answer := Answer{ApprovalID: testutil.ID("approval"), Verdict: VerdictApprove, ReasonCode: ReasonAsRequested}

	tests := map[string]struct {
		actor  access.Actor
		answer func(*Answer)
		want   error
	}{
		"APPR-020 a key without the permission":    {access.Actor{Kind: access.KindAPIKey, ID: "apikey:1", ProjectID: project, Scopes: []string{"runs:read"}}, nil, access.ErrForbidden},
		"APPR-020 a run token":                     {access.Actor{Kind: access.KindRunToken, ID: "run", ProjectID: project, Scopes: []string{"*"}}, nil, ErrNotApprover},
		"APPR-020 a stream token":                  {access.Actor{Kind: access.KindSSEToken, ID: "tab", ProjectID: project, Scopes: []string{"*"}}, nil, ErrNotApprover},
		"APPR-021 an actor of another project":     {access.Actor{Kind: access.KindUser, ID: "ana", ProjectID: testutil.ID("other")}, nil, access.ErrForbidden},
		"APPR-060 a channel that takes no answers": {access.Actor{Kind: access.KindInternal, ID: "ops"}, func(a *Answer) { a.Channel = Notifications{}.Name() }, ErrInvalidRequest},
		"APPR-014 an unknown verdict":              {access.Actor{Kind: access.KindInternal, ID: "ops"}, func(a *Answer) { a.Verdict = "maybe" }, ErrInvalidRequest},
		"APPR-021 an id that is no id":             {access.Actor{Kind: access.KindInternal, ID: "ops"}, func(a *Answer) { a.ApprovalID = "x" }, ErrApprovalNotFound},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, err := New(Config{
				Permission: "pipelines:write", Reads: store.New(nil), Runs: noRuns{t},
				Channels: []Channel{Dashboard{}, Notifications{}},
			})
			require.NoError(t, err)
			given := answer
			if test.answer != nil {
				test.answer(&given)
			}
			_, err = s.Decide(t.Context(), scope, test.actor, given)
			require.ErrorIs(t, err, test.want)
		})
	}
}
