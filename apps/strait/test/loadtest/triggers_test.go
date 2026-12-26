//go:build loadtest && integration

package loadtest

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"
)

func TestTriggers_BasicTrigger(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	tgt := newTargeter("POST", "/v2/jobs/"+jobID+"/trigger", func() []byte {
		return fmt.Appendf(nil, `{"payload":{"id":"%s"}}`, newID())
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "basic-trigger", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "basic-trigger", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "basic-trigger", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestTriggers_WithUniqueIdempotencyKeys(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	tgt := func(tgt *vegeta.Target) error {
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/jobs/" + jobID + "/trigger"
		tgt.Header = internalHeader()
		tgt.Header.Set("X-Idempotency-Key", "idem-"+newID())
		tgt.Body = []byte(`{"payload":{}}`)
		return nil
	}

	// LOAD-015: each key is new, so each accepted trigger makes exactly one run.
	created := 0
	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "trigger-idem-unique", tgt)
		created += m.StatusCodes["201"]
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "trigger-idem-unique", tgt)
		created += m.StatusCodes["201"]
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "trigger-idem-unique", tgt)
		created += m.StatusCodes["201"]
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})

	runs, err := testStore.CountRunsForJobSince(context.Background(), jobID, time.Hour)
	require.NoError(t, err)
	t.Logf("LOAD-015 unique keys: %d triggers answered 201, %d runs written", created, runs)
	assert.Positive(t, created)
	assert.Equal(t, created, runs, "LOAD-015: a trigger with a new key must make exactly one run")
}

func TestTriggers_SameIdempotencyKey(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	fixedKey := "idem-fixed-" + newID()

	tgt := func(tgt *vegeta.Target) error {
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/jobs/" + jobID + "/trigger"
		tgt.Header = internalHeader()
		tgt.Header.Set("X-Idempotency-Key", fixedKey)
		tgt.Body = []byte(`{"payload":{"same":"key"}}`)
		return nil
	}

	// The first request finishes alone: a repeat that arrives while it runs is answered 409.
	var first vegeta.Target
	require.NoError(t, tgt(&first))
	req, err := first.Request()
	require.NoError(t, err)
	resp, err := httpClient.Do(req.WithContext(t.Context()))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusCreated, resp.StatusCode)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "trigger-idem-same", tgt)
		assertSuccessRate(t, m, 0.99)
		// A repeat of the key replays the first answer, status and all.
		assertStatusCodes(t, m, "201")
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "trigger-idem-same", tgt)
		assertAdmittedSuccessRate(t, m, 0.99)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "trigger-idem-same", tgt)
		assertAdmittedSuccessRate(t, m, 0.99)
	})

	runs, err := testStore.CountRunsForJobSince(context.Background(), jobID, time.Hour)
	require.NoError(t, err)
	t.Logf("LOAD-015 same key: %d runs written", runs)
	assert.Equal(t, 1, runs, "LOAD-015: every request carried the same key, so they make one run")
}

func TestTriggers_DelayedScheduling(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	tgt := newTargeter("POST", "/v2/jobs/"+jobID+"/trigger", func() []byte {
		future := time.Now().UTC().Add(1 * time.Hour).Format(time.RFC3339)
		return fmt.Appendf(nil, `{"payload":{"delayed":true},"scheduled_at":"%s"}`, future)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "trigger-delayed", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "trigger-delayed", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "trigger-delayed", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestTriggers_WithPriority(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	var counter atomic.Int64
	tgt := newTargeter("POST", "/v2/jobs/"+jobID+"/trigger", func() []byte {
		n := counter.Add(1)
		priority := n % 11
		return fmt.Appendf(nil, `{"payload":{"n":%d},"priority":%d}`, n, priority)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "trigger-priority", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "trigger-priority", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "trigger-priority", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestTriggers_BulkTrigger(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	tgt := newTargeter("POST", "/v2/jobs/"+jobID+"/bulk-trigger", func() []byte {
		var items strings.Builder
		for i := range 10 {
			if i > 0 {
				items.WriteString(",")
			}
			_, _ = fmt.Fprintf(&items, `{"payload":{"i":%d},"idempotency_key":"blk-%s"}`, i, newID())
		}
		return fmt.Appendf(nil, `{"items":[%s]}`, items.String())
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "bulk-trigger", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "bulk-trigger", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "bulk-trigger", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestTriggers_ConcurrentSameJob(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	tgt := newTargeter("POST", "/v2/jobs/"+jobID+"/trigger", func() []byte {
		return fmt.Appendf(nil, `{"payload":{"ts":%d}}`, time.Now().UnixNano())
	})

	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "concurrent-same-job", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestTriggers_ConcurrentDifferentJobs(t *testing.T) {
	projectID := newProject(t)
	jobIDs := seedManyJobs(t, projectID, 10)

	var counter atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		idx := counter.Add(1) % int64(len(jobIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/jobs/" + jobIDs[idx] + "/trigger"
		tgt.Header = internalHeader()
		tgt.Body = fmt.Appendf(nil, `{"payload":{"n":%d}}`, counter.Load())
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "concurrent-diff-jobs", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "concurrent-diff-jobs", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "concurrent-diff-jobs", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestTriggers_AfterJobUpdate(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	httpDo(t, "PATCH", "/v2/jobs/"+jobID+"/", `{"name":"updated-v2","max_attempts":5}`, nil)

	tgt := newTargeter("POST", "/v2/jobs/"+jobID+"/trigger", func() []byte {
		return fmt.Appendf(nil, `{"payload":{"ver":"v2","id":"%s"}}`, newID())
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "trigger-after-update", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "trigger-after-update", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "trigger-after-update", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestTriggers_LargePayload(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	largeValue := strings.Repeat("x", 10000)
	tgt := newTargeter("POST", "/v2/jobs/"+jobID+"/trigger", func() []byte {
		return fmt.Appendf(nil, `{"payload":{"id":"%s","data":"%s"}}`, newID(), largeValue)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "trigger-large-payload", tgt, withRate(50))
		assertSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "trigger-large-payload", tgt, withWorkers(20))
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "trigger-large-payload", tgt)
		assertAdmittedSuccessRate(t, m, 0.85)
		assertNoServerErrors(t, m)
	})
}

func TestTriggers_RapidFire(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	tgt := newTargeter("POST", "/v2/jobs/"+jobID+"/trigger", func() []byte {
		return fmt.Appendf(nil, `{"payload":{"ts":%d}}`, time.Now().UnixNano())
	})

	t.Run("rapid-baseline", func(t *testing.T) {
		m := runBaseline(t, "rapid-fire", tgt, withRate(500))
		assertSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("rapid-stress", func(t *testing.T) {
		m := runStress(t, "rapid-fire", tgt, withWorkers(100))
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}
