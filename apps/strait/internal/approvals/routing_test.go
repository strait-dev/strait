package approvals

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

func goodRoute() Route {
	return Route{Name: "payments", ToolID: testutil.ID("tool"), Approvers: []string{"user-a"}}
}

func TestRouteSelection(t *testing.T) {
	t.Parallel()
	tool := Route{ID: "3", ToolID: "tool"}
	tier := Route{ID: "2", RiskTier: "critical", Priority: 100}
	tag := Route{ID: "1", Tag: "money", Priority: 1000}

	tests := map[string]struct {
		routes []Route
		want   string
	}{
		"APPR-004 the one route that matches wins":          {[]Route{tier}, "2"},
		"APPR-007 a tool wins over a tier and a tag":        {[]Route{tag, tier, tool}, "3"},
		"APPR-007 a tier wins over a tag":                   {[]Route{tag, tier}, "2"},
		"APPR-007 priority breaks a tie":                    {[]Route{{ID: "a", Tag: "x"}, {ID: "b", Tag: "y", Priority: 1}}, "b"},
		"APPR-007 the lowest id breaks a tie of priorities": {[]Route{{ID: "b", Tag: "x"}, {ID: "a", Tag: "y"}}, "a"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, ok := mostSpecific(test.routes)
			require.True(t, ok)
			assert.Equal(t, test.want, got.ID)
		})
	}

	t.Run("APPR-005 no route matches", func(t *testing.T) {
		t.Parallel()
		_, ok := mostSpecific(nil)
		assert.False(t, ok)
	})
}

func TestRouteChecks(t *testing.T) {
	t.Parallel()

	t.Run("APPR-009 a route with no timeout gets the default", func(t *testing.T) {
		t.Parallel()
		got, err := prepareRoute(goodRoute())
		require.NoError(t, err)
		assert.Equal(t, 7*24*time.Hour, got.Timeout)
		assert.Equal(t, string(TimeoutReject), got.TimeoutOutcome)
	})

	refused := map[string]func(*Route){
		"APPR-006 no approvers":                  func(r *Route) { r.Approvers = nil },
		"APPR-006 everybody as an approver":      func(r *Route) { r.Approvers = []string{anyMember} },
		"APPR-006 the admins as an approver":     func(r *Route) { r.Approvers = []string{anyAdmin} },
		"APPR-006 an empty approver":             func(r *Route) { r.Approvers = []string{""} },
		"APPR-006 an approver with a space":      func(r *Route) { r.Approvers = []string{" user-a"} },
		"APPR-006 a role that is not an id":      func(r *Route) { r.Approvers = []string{"role:admin"} },
		"APPR-006 a key that is not an id":       func(r *Route) { r.Approvers = []string{"apikey:deploy"} },
		"APPR-006 a key without apikey:":         func(r *Route) { r.Approvers = []string{"key_01ma47ahe7fhfrztc0j3r8me8g"} },
		"APPR-006 everybody to escalate to":      func(r *Route) { r.EscalateTo, r.EscalateAfter = []string{anyMember}, time.Hour },
		"APPR-009 a timeout over the maximum":    func(r *Route) { r.Timeout = 31 * 24 * time.Hour },
		"APPR-009 a negative timeout":            func(r *Route) { r.Timeout = -time.Hour },
		"APPR-009 a timeout under a second":      func(r *Route) { r.Timeout = time.Millisecond },
		"APPR-009 an extension over the maximum": func(r *Route) { r.TimeoutOutcome, r.EscalateTo, r.Timeout = "escalate", []string{"b"}, 16*24*time.Hour },
		"APPR-042 a timeout that approves":       func(r *Route) { r.TimeoutOutcome = string(TimeoutApprove) },
		"APPR-042 an unknown outcome":            func(r *Route) { r.TimeoutOutcome = "ignore" },
		"APPR-044 a list with no time":           func(r *Route) { r.EscalateTo = []string{"b"} },
		"APPR-044 a time with no list":           func(r *Route) { r.EscalateAfter = time.Hour },
		"APPR-044 a time at the timeout":         func(r *Route) { r.EscalateTo, r.Timeout, r.EscalateAfter = []string{"b"}, time.Hour, time.Hour },
		"APPR-044 outcome escalate with no list": func(r *Route) { r.TimeoutOutcome = "escalate" },
		"APPR-044 two escalations": func(r *Route) {
			r.TimeoutOutcome, r.EscalateTo, r.EscalateAfter = "escalate", []string{"b"}, time.Hour
		},
		"APPR-004 no name":                     func(r *Route) { r.Name = "  " },
		"APPR-004 no selector":                 func(r *Route) { r.ToolID = "" },
		"APPR-004 two selectors":               func(r *Route) { r.Tag = "money" },
		"APPR-004 an unknown risk tier":        func(r *Route) { r.ToolID, r.RiskTier = "", "scary" },
		"APPR-004 a channel that is not an id": func(r *Route) { r.ChannelIDs = []string{"slack"} },
	}
	for name, change := range refused {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := goodRoute()
			change(&r)
			_, err := prepareRoute(r)
			require.ErrorIs(t, err, ErrInvalidRoute)
		})
	}
}

func TestSettingsChecks(t *testing.T) {
	t.Parallel()
	require.NoError(t, checkSettings(Settings{ReasonCodes: []string{"budget_owner_said_yes"}}))
	for _, codes := range [][]string{{"Upper"}, {""}, {ReasonTimedOut}, {ReasonTooRisky}, {"mine", "mine"}, {strings.Repeat("a", 65)}} {
		t.Run("APPR-018 project codes "+strings.Join(codes, ","), func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, checkSettings(Settings{ReasonCodes: codes}), ErrInvalidSettings)
		})
	}
}
