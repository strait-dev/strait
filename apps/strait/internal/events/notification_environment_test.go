package events

import (
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A channel pinned to an environment is told only of runs of that environment,
// and of none when the run can no longer be read.
func TestRunNotificationStaysInItsEnvironment(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		runEnvironment string
		want           []string
	}{
		"DB-050 a staging run":                   {runEnvironment: "env-staging", want: []string{"project-wide", "staging"}},
		"DB-050 a run with no known environment": {runEnvironment: "", want: []string{"project-wide"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			event := &batchEvent{
				event: store.OutboxEvent{ID: "event-1", ProjectID: "proj-1"},
				run:   &runPayload{RunID: "run-1", ProjectID: "proj-1", State: string(domain.RunStateFailed)},
				channels: []store.OutboxChannelTarget{
					{ID: "project-wide"},
					{ID: "staging", EnvironmentID: "env-staging"},
					{ID: "production", EnvironmentID: "env-production"},
				},
			}

			rows, err := notificationRows(event, store.OutboxRunDetail{EnvironmentID: tc.runEnvironment}, time.Now())
			require.NoError(t, err)

			assert.ElementsMatch(t, tc.want, lo.Map(rows, func(d domain.NotificationDelivery, _ int) string { return d.ChannelID }))
		})
	}
}

// PagerDuty opens an alert for each delivery and nothing closes it, so a run that needs nobody makes none.
func TestPagerDutyHearsOnlyOfRunsThatNeedSomeone_EVT167(t *testing.T) {
	t.Parallel()

	for state, want := range map[domain.RunStateName][]string{
		domain.RunStateCompleted:  {"slack"},
		domain.RunStateCanceled:   {"slack"},
		domain.RunStateFailed:     {"slack", "pagerduty"},
		domain.RunStateDeadLetter: {"slack", "pagerduty"},
		domain.RunStateExpired:    {"slack", "pagerduty"},
		domain.RunStateTimedOut:   {"slack", "pagerduty"},
	} {
		t.Run(string(state), func(t *testing.T) {
			t.Parallel()
			event := &batchEvent{
				event: store.OutboxEvent{ID: "event-1", ProjectID: "proj-1"},
				run:   &runPayload{RunID: "run-1", ProjectID: "proj-1", State: string(state)},
				channels: []store.OutboxChannelTarget{
					{ID: "slack", Type: domain.ChannelTypeSlack},
					{ID: "pagerduty", Type: domain.ChannelTypePagerDuty},
				},
			}

			rows, err := notificationRows(event, store.OutboxRunDetail{}, time.Now())
			require.NoError(t, err)

			assert.ElementsMatch(t, want, lo.Map(rows, func(d domain.NotificationDelivery, _ int) string { return d.ChannelID }))
		})
	}
}
