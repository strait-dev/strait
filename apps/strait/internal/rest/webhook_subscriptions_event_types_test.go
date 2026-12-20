package rest

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

func TestWebhookSubscriptionEventTypes(t *testing.T) {
	t.Parallel()

	create := func(t *testing.T, eventTypes string) int {
		t.Helper()
		return postWebhookSub(t, fmt.Sprintf(
			`{"project_id":"proj-1","webhook_url":"https://example.com/hook","event_types":%s}`, eventTypes)).Code
	}

	for _, state := range domain.RunStates() {
		t.Run("EVT-076 accepts run."+string(state), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, http.StatusCreated, create(t, fmt.Sprintf(`["run.%s"]`, state)))
		})
	}
	for _, what := range []string{"requested", "escalated", "approved", "rejected", "expired", "canceled"} {
		t.Run("EVT-076 accepts approval."+what, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, http.StatusCreated, create(t, fmt.Sprintf(`["approval.%s"]`, what)))
		})
	}
	t.Run("EVT-076 rejects an empty list", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, http.StatusUnprocessableEntity, create(t, `[]`))
	})
	for name, eventTypes := range map[string]string{
		"an unknown type":     `["totally.bogus.event"]`,
		"an unknown state":    `["run.exploded"]`,
		"an old state name":   `["run.executing"]`,
		"one bad among good":  `["run.completed","run.exploded"]`,
		"the capture topic":   `["run.state_changed"]`,
		"an approval topic":   `["approval.state_changed"]`,
		"an empty event type": `[""]`,
	} {
		t.Run("EVT-076 rejects "+name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, http.StatusBadRequest, create(t, eventTypes))
		})
	}
}
