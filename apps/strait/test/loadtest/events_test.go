//go:build loadtest && integration

package loadtest

import (
	"fmt"
	"sync/atomic"
	"testing"

	vegeta "github.com/tsenart/vegeta/v12/lib"
)

func TestEvents_ListEventTriggers(t *testing.T) {
	projectID := newProject(t)
	for range 10 {
		seedEventTrigger(t, projectID)
	}

	tgt := newTargeter("GET", "/v1/events/", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-event-triggers", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-event-triggers", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-event-triggers", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestEvents_GetEventTrigger(t *testing.T) {
	projectID := newProject(t)
	_, eventKey := seedEventTrigger(t, projectID)

	tgt := newTargeter("GET", "/v1/events/"+eventKey, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-event-trigger", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-event-trigger", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "get-event-trigger", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestEvents_GetEventTriggerStats(t *testing.T) {
	projectID := newProject(t)
	for range 10 {
		seedEventTrigger(t, projectID)
	}

	tgt := newTargeter("GET", "/v1/events/stats", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "event-trigger-stats", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "event-trigger-stats", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "event-trigger-stats", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestEvents_SendEvent(t *testing.T) {
	projectID := newProject(t)
	// Each baseline request ends a wait of its own.
	eventKeys := make([]string, baselineRequests())
	for i := range eventKeys {
		_, eventKeys[i] = seedEventTrigger(t, projectID)
	}

	var counter atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := counter.Add(1) - 1
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v1/events/" + eventKeys[i%int64(len(eventKeys))] + "/send"
		tgt.Header = internalHeader()
		tgt.Header.Set("X-Project-Id", projectID)
		tgt.Body = fmt.Appendf(nil, `{"payload":{"data":"%s"}}`, newID())
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "send-event", tgt)
		assertSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "send-event", tgt)
		assertNoServerErrors(t, m)
	})
}

func TestEvents_SendEventByPrefix(t *testing.T) {
	projectID := newProject(t)
	for range 5 {
		seedEventTrigger(t, projectID)
	}

	send := newTargeter("POST", "/v1/events/prefix/load/send", func() []byte {
		return fmt.Appendf(nil, `{"payload":{"data":"%s"}}`, newID())
	})
	tgt := func(tgt *vegeta.Target) error {
		err := send(tgt)
		tgt.Header.Set("X-Project-Id", projectID)
		return err
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "send-event-prefix", tgt)
		assertSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "send-event-prefix", tgt)
		assertNoServerErrors(t, m)
	})
}

func TestEvents_CancelEventTrigger(t *testing.T) {
	projectID := newProject(t)

	eventKeys := make([]string, baselineRequests())
	for i := range eventKeys {
		_, eventKeys[i] = seedEventTrigger(t, projectID)
	}

	var counter atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := counter.Add(1) - 1
		pos := i % int64(len(eventKeys))
		tgt.Method = "DELETE"
		tgt.URL = baseURL + "/v1/events/" + eventKeys[pos]
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "cancel-event-trigger", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
}

func TestEvents_PurgeEventTriggers(t *testing.T) {
	projectID := newProject(t)
	for range 10 {
		seedEventTrigger(t, projectID)
	}

	tgt := newTargeter("POST", "/v1/events/purge", func() []byte {
		return []byte(`{"older_than_days":1}`)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "purge-events", tgt)
		assertSuccessRate(t, m, 0.99)
		assertNoServerErrors(t, m)
	})
}
