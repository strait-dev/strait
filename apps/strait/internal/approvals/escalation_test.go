package approvals

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/store"
)

func TestDue(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	at := func(d time.Duration) *time.Time { return new(now.Add(d)) }

	tests := map[string]struct {
		approval Approval
		want     step
	}{
		"APPR-009 no expiry":                          {Approval{}, stepNone},
		"APPR-038 APPR-039 at the expiry":             {Approval{ExpiresAt: at(0)}, stepExpire},
		"APPR-039 a second before the expiry":         {Approval{ExpiresAt: at(time.Second)}, stepNone},
		"APPR-042 a cost gate at its timeout":         {Approval{ExpiresAt: at(0), TimeoutOutcome: "approve"}, stepApprove},
		"APPR-043 before the escalation":              {Approval{ExpiresAt: at(time.Hour), EscalateAt: at(time.Second)}, stepNone},
		"APPR-044 at the escalation":                  {Approval{ExpiresAt: at(time.Hour), EscalateAt: at(0)}, stepEscalate},
		"APPR-036 already escalated":                  {Approval{ExpiresAt: at(time.Hour), EscalateAt: at(0), EscalatedAt: at(0)}, stepNone},
		"APPR-044 escalation and expiry both passed":  {Approval{ExpiresAt: at(0), EscalateAt: at(-time.Hour)}, stepExpire},
		"APPR-045 at the expiry after the escalation": {Approval{ExpiresAt: at(0), EscalateAt: at(-time.Hour), EscalatedAt: at(-time.Hour)}, stepExpire},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, due(&test.approval, now))
		})
	}

	t.Run("APPR-047 an approval whose run ended is canceled and not expired", func(t *testing.T) {
		t.Parallel()
		ends, escalations := planTimers([]Approval{{ID: "a", RunID: "r", ExpiresAt: at(0)}}, nil, now)
		assert.Empty(t, escalations)
		assert.Equal(t, []store.ApprovalEnd{{ID: "a", State: StateCanceled, ReasonCode: ReasonRunEnded}}, ends)
	})
}
