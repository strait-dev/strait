//go:build integration

package journey

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// subscribe adds a webhook subscription to run.completed at url and returns
// its signing secret.
func (j *journey) subscribe(url string) string {
	j.t.Helper()
	var out struct {
		ID            string `json:"id"`
		SigningSecret string `json:"signing_secret"`
	}
	j.must(http.MethodPost, "/v2/webhook-subscriptions", map[string]any{
		"project_id": j.ProjectID(), "webhook_url": url, "event_types": []string{domain.WebhookEventRunCompleted},
	}, http.StatusCreated, &out)
	require.NotEmpty(j.t, out.SigningSecret)
	return out.SigningSecret
}

// signedBy reports whether a webhook delivery carries the v1 signature of its
// timestamp and body under secret.
func signedBy(c customerCall, secret string) bool {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(c.Header.Get("X-Strait-Timestamp") + "." + string(c.Body)))
	want := "v1=" + hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(want), []byte(c.Header.Get("X-Strait-Signature")))
}

// namesRun reports whether a body names the run, by its public id or its UUID.
func namesRun(body []byte, runID string) bool {
	text := string(body)
	return strings.Contains(text, runID) || strings.Contains(text, publicid.Encode(domain.IDPrefixRun, runID))
}

// callsNaming returns the calls whose body names the run.
func callsNaming(c *customer, runID string) []customerCall {
	var out []customerCall
	for _, call := range c.Calls() {
		if namesRun(call.Body, runID) {
			out = append(out, call)
		}
	}
	return out
}

// TestE2E032_EventTriggerStartsRun sends two events to a source whose trigger
// filters on the event type: the matching one starts one run of the job with
// the event, and the other starts nothing.
func TestE2E032_EventTriggerStartsRun(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	c := j.newCustomer(answerOK)
	jobID := j.createJob(name("e2e032"), c.URL(), nil)
	sourceName := name("e2e032-orders")
	var source struct {
		ID string `json:"id"`
	}
	j.must(http.MethodPost, "/v2/event-sources", map[string]any{"project_id": j.ProjectID(), "name": sourceName},
		http.StatusCreated, &source)
	j.must(http.MethodPost, "/v2/event-triggers", map[string]any{
		"event_source_id": source.ID,
		"filter":          map[string]any{"eq": [][]any{{"type", "order.paid"}}},
		"target":          map[string]any{"kind": "job", "id": jobID},
	}, http.StatusCreated, nil)

	send := func(payload map[string]any) int {
		var out struct {
			Dispatched *int `json:"dispatched"`
		}
		j.must(http.MethodPost, "/v2/events", map[string]any{
			"project_id": j.ProjectID(), "source": sourceName, "payload": payload,
		}, http.StatusCreated, &out)
		require.NotNil(t, out.Dispatched, "an event of a source says what it started")
		return *out.Dispatched
	}
	assert.Equal(t, 0, send(map[string]any{"type": "order.refunded", "order": "o-31"}), "a filtered out event starts nothing")
	assert.Equal(t, 1, send(map[string]any{"type": "order.paid", "order": "o-32"}), "a matching event starts one run")

	runsOf := func() []run {
		raws := j.page("/v2/runs?target_id=" + jobID)
		out := make([]run, 0, len(raws))
		for _, raw := range raws {
			var r run
			require.NoError(t, json.Unmarshal(raw, &r))
			out = append(out, r)
		}
		return out
	}
	j.eventually(30*time.Second, "the run of the matching event", func() bool { return len(runsOf()) >= 1 }, nil)
	time.Sleep(2 * time.Second)
	runs := runsOf()
	require.Len(t, runs, 1, "only the matching event starts a run")
	done := j.waitEnded(runs[0].ID, time.Minute)
	assert.Equal(t, "completed", done.Status)
	calls := c.CallsFor(runs[0].ID)
	require.Len(t, calls, 1)
	assert.Contains(t, string(calls[0].Body), "o-32", "the run gets the event")
	assert.NotContains(t, string(calls[0].Body), "o-31")
}

// TestE2E033_WebhookSubscriptionDelivers subscribes a receiver that fails its
// first delivery: the delivery is tried again, each attempt carries a valid
// signature of the subscription's secret, and the receiver accepts it once.
func TestE2E033_WebhookSubscriptionDelivers(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	var failed atomic.Bool
	receiver := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		if failed.CompareAndSwap(false, true) {
			return reply(w, http.StatusServiceUnavailable, `{}`)
		}
		return reply(w, http.StatusOK, `{}`)
	})
	secret := j.subscribe(receiver.URL())
	c := j.newCustomer(answerOK)
	jobID := j.createJob(name("e2e033"), c.URL(), nil)

	runID := j.trigger(jobID, map[string]any{"payload": map[string]any{"order": "o-33"}})
	require.Equal(t, "completed", j.waitEnded(runID, time.Minute).Status)
	j.eventually(time.Minute, "an accepted delivery of the run", func() bool {
		for _, call := range callsNaming(receiver, runID) {
			if call.Status == http.StatusOK {
				return true
			}
		}
		return false
	}, func() string { return fmt.Sprintf("%d deliveries", len(receiver.Calls())) })
	time.Sleep(3 * time.Second)

	deliveries := callsNaming(receiver, runID)
	require.Len(t, deliveries, 2, "one failed attempt, then one accepted")
	assert.Equal(t, http.StatusServiceUnavailable, deliveries[0].Status)
	assert.Equal(t, http.StatusOK, deliveries[1].Status)
	for i, d := range deliveries {
		assert.True(t, signedBy(d, secret), "attempt %d carries the subscription's signature", i+1)
		assert.False(t, signedBy(d, secret+"x"), "attempt %d is not signed by another secret", i+1)
		var body struct {
			EventType string `json:"event_type"`
			Type      string `json:"type"`
		}
		require.NoError(t, json.Unmarshal(d.Body, &body))
		assert.Contains(t, []string{body.EventType, body.Type}, domain.WebhookEventRunCompleted, "body %s", d.Body)
	}
	assert.Equal(t, deliveries[0].Header.Get("X-Strait-Replay-Key"), deliveries[1].Header.Get("X-Strait-Replay-Key"),
		"the attempts of one delivery share its replay key, so a receiver drops a repeat")
	assert.NotEqual(t, deliveries[0].Header.Get("X-Strait-Idempotency-Key"), deliveries[1].Header.Get("X-Strait-Idempotency-Key"),
		"each attempt has its own idempotency key")
}

// TestE2E034_CircuitBreakerPausesDelivery sends the run ends of four runs to a
// receiver that is down: after five failures the breaker opens and nothing is
// sent while it is open, and once the receiver is up again and the breaker lets
// a probe through, every run's delivery arrives. The breaker reads monotonic
// time and stays open a minute, so the journey waits that minute.
func TestE2E034_CircuitBreakerPausesDelivery(t *testing.T) {
	t.Parallel()
	j := start(t, nil)
	var down atomic.Bool
	down.Store(true)
	receiver := j.newCustomer(func(w http.ResponseWriter, _ *http.Request, _ customerCall) int {
		if down.Load() {
			return reply(w, http.StatusServiceUnavailable, `{}`)
		}
		return reply(w, http.StatusOK, `{}`)
	})
	j.subscribe(receiver.URL())
	c := j.newCustomer(answerOK)
	jobID := j.createJob(name("e2e034"), c.URL(), nil)

	runIDs := make([]string, 4)
	for i := range runIDs {
		runIDs[i] = j.trigger(jobID, map[string]any{"payload": map[string]any{"i": i}})
	}
	for _, id := range runIDs {
		require.Equal(t, "completed", j.waitEnded(id, time.Minute).Status)
	}
	j.eventually(time.Minute, "five failed deliveries", func() bool { return len(receiver.Calls()) >= 5 },
		func() string { return fmt.Sprintf("%d deliveries", len(receiver.Calls())) })
	time.Sleep(2 * time.Second)
	opened := len(receiver.Calls())
	time.Sleep(20 * time.Second)
	assert.Len(t, receiver.Calls(), opened, "an open breaker sends nothing, though retries are due every 5 s")

	down.Store(false)
	accepted := func(runID string) bool {
		for _, call := range callsNaming(receiver, runID) {
			if call.Status == http.StatusOK {
				return true
			}
		}
		return false
	}
	j.eventually(3*time.Minute, "every run's delivery after the breaker closes", func() bool {
		for _, id := range runIDs {
			if !accepted(id) {
				return false
			}
		}
		return true
	}, func() string { return fmt.Sprintf("%d deliveries", len(receiver.Calls())) })
	for _, id := range runIDs {
		var ok int
		for _, call := range callsNaming(receiver, id) {
			if call.Status == http.StatusOK {
				ok++
			}
		}
		assert.Equal(t, 1, ok, "run %s is delivered once", id)
	}
}

// sse collects the data lines of a server-sent events stream until the test ends.
type sse struct {
	mu    sync.Mutex
	lines []string
}

// openActivityStream opens the project's activity stream and reads it in the
// background until the test ends.
func (j *journey) openActivityStream() *sse {
	j.t.Helper()
	ctx, cancel := context.WithCancel(j.ctx())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, j.apiURL()+"/v2/activity/stream", http.NoBody)
	require.NoError(j.t, err)
	req.Header.Set("X-Internal-Secret", j.InternalSecret())
	req.Header.Set("X-Project-Id", j.ProjectID())
	req.Header.Set("Accept", "text/event-stream")
	resp, err := (&http.Client{Transport: http.DefaultTransport}).Do(req)
	require.NoError(j.t, err, "open the activity stream")
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		cancel()
		require.Equal(j.t, http.StatusOK, resp.StatusCode, "open the activity stream")
	}
	s := &sse{}
	readers := tasks.New(j.t)
	readers.Go(func() {
		defer resp.Body.Close()
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 4<<20)
		for scanner.Scan() {
			if data, ok := strings.CutPrefix(scanner.Text(), "data:"); ok {
				s.mu.Lock()
				s.lines = append(s.lines, strings.TrimSpace(data))
				s.mu.Unlock()
			}
		}
	})
	j.t.Cleanup(func() {
		cancel()
		readers.Wait()
	})
	return s
}

// naming returns the data lines that name the run.
func (s *sse) naming(runID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, line := range s.lines {
		if namesRun([]byte(line), runID) {
			out = append(out, line)
		}
	}
	return out
}

// eventIDs returns the distinct event_id fields of JSON values.
func eventIDs(t *testing.T, values [][]byte) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, v := range values {
		var e struct {
			EventID string `json:"event_id"`
		}
		if json.Unmarshal(v, &e) == nil && e.EventID != "" {
			out[e.EventID]++
		}
	}
	return out
}

// drainLines splits the requests of a log drain into lines, whether a request
// is a JSON array or one value per line.
func drainLines(calls []customerCall) [][]byte {
	var out [][]byte
	for _, call := range calls {
		var array []json.RawMessage
		if json.Unmarshal(call.Body, &array) == nil {
			for _, v := range array {
				out = append(out, v)
			}
			continue
		}
		for line := range strings.SplitSeq(string(call.Body), "\n") {
			if strings.TrimSpace(line) != "" {
				out = append(out, []byte(line))
			}
		}
	}
	return out
}

// TestEVT251_RunEndReachesEverySink finishes one run with every sink set up: the
// activity stream, a webhook subscription, a notification channel, a log drain
// and the ClickHouse export each get the run's end once, or at least once with
// the same id to drop repeats by, and none of them carries a secret of the
// project.
func TestEVT251_RunEndReachesEverySink(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err, "start clickhouse")
	t.Cleanup(func() { _ = server.Terminate(context.WithoutCancel(ctx)) })
	j := start(t, map[string]string{
		"CLICKHOUSE_ENABLED":              "true",
		"CLICKHOUSE_URL":                  server.URL,
		"CLICKHOUSE_DATABASE":             testutil.TestClickHouseDatabase,
		"CLICKHOUSE_EXPORT_ENABLED":       "true",
		"LOG_DRAIN_ALLOWED_PRIVATE_HOSTS": "127.0.0.1",
	})
	analytics, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = analytics.Close() })

	hook, channel, drain := j.newCustomer(answerOK), j.newCustomer(answerOK), j.newCustomer(answerOK)
	subscriptionSecret := j.subscribe(hook.URL())
	channelSecret := "chan_secret_" + strings.Repeat("c", 24)
	j.must(http.MethodPost, "/v2/notification-channels", map[string]any{
		"name": name("evt251"), "channel_type": "webhook",
		"config": map[string]any{"url": channel.URL(), "secret": channelSecret},
	}, http.StatusCreated, nil)
	drainToken := "drain_token_" + strings.Repeat("d", 24)
	j.must(http.MethodPost, "/v2/log-drains", map[string]any{
		"project_id": j.ProjectID(), "name": name("evt251"), "drain_type": "http", "endpoint_url": drain.URL(),
		"auth_type": "bearer", "auth_config": map[string]any{"token": drainToken},
	}, http.StatusCreated, nil)
	var key struct {
		Key string `json:"key"`
	}
	j.must(http.MethodPost, "/v2/api-keys", map[string]any{
		"name": name("evt251-key"), "project_id": j.ProjectID(), "scopes": []string{"jobs:trigger"}, "expires_in_days": 1,
	}, http.StatusCreated, &key)
	stream := j.openActivityStream()

	var runToken atomic.Value
	c := j.newCustomer(func(w http.ResponseWriter, r *http.Request, _ customerCall) int {
		runToken.Store(r.Header.Get("X-Run-Token"))
		return reply(w, http.StatusOK, `{"done":true}`)
	})
	endpointSecret := "whsec_sealed_" + strings.Repeat("e", 32)
	jobID := j.createJob(name("evt251"), c.URL(), map[string]any{"endpoint_signing_secret": endpointSecret})
	trigger := j.callWith(bearer(key.Key), http.MethodPost, "/v2/jobs/"+jobID+"/trigger", map[string]any{"payload": map[string]any{"order": "o-251"}})
	require.Equal(t, http.StatusCreated, trigger.Status, "%s", trigger.Body)
	var triggered struct {
		ID string `json:"id"`
	}
	require.NoError(t, trigger.Decode(&triggered))
	runID := triggered.ID
	require.Equal(t, "completed", j.waitEnded(runID, time.Minute).Status)

	completedOnStream := func() []string {
		var out []string
		for _, line := range stream.naming(runID) {
			if strings.Contains(line, `"completed"`) {
				out = append(out, line)
			}
		}
		return out
	}
	clickhouseRows := func() int {
		row, err := analytics.QueryRow(ctx, `SELECT count() FROM run_analytics WHERE project_id = ? AND run_id = ?`, j.ProjectID(), runID)
		if err != nil {
			return -1
		}
		var n uint64
		if row.Scan(&n) != nil {
			return -1
		}
		return int(n)
	}
	j.eventually(2*time.Minute, "the run's end in every sink", func() bool {
		return len(completedOnStream()) > 0 && len(callsNaming(hook, runID)) > 0 && len(callsNaming(channel, runID)) > 0 &&
			len(callsNaming(drain, runID)) > 0 && clickhouseRows() > 0
	}, func() string {
		return fmt.Sprintf("stream %d, webhook %d, channel %d, drain %d, clickhouse %d", len(completedOnStream()),
			len(callsNaming(hook, runID)), len(callsNaming(channel, runID)), len(callsNaming(drain, runID)), clickhouseRows())
	})
	time.Sleep(5 * time.Second)

	streamValues := make([][]byte, 0, len(completedOnStream()))
	for _, line := range completedOnStream() {
		streamValues = append(streamValues, []byte(line))
	}
	t.Logf("EVT-251 stream lines of the run's end: %d", len(streamValues))
	assert.Len(t, eventIDs(t, streamValues), 1, "the stream has the run's end under one event id")

	hookCalls := callsNaming(hook, runID)
	assert.Len(t, hookCalls, 1, "the webhook gets the run's end once")
	for _, call := range hookCalls {
		assert.True(t, signedBy(call, subscriptionSecret), "the webhook delivery is signed")
	}
	channelCalls := callsNaming(channel, runID)
	channelIDs := map[string]bool{}
	for _, call := range channelCalls {
		channelIDs[call.Header.Get("X-Strait-Delivery-Id")] = true
	}
	assert.Len(t, channelIDs, 1, "the channel gets the run's end under one delivery id, from %d requests", len(channelCalls))

	drainCalls := callsNaming(drain, runID)
	var drainOfRun [][]byte
	for _, line := range drainLines(drainCalls) {
		if namesRun(line, runID) {
			drainOfRun = append(drainOfRun, line)
		}
	}
	assert.Len(t, eventIDs(t, drainOfRun), 1, "the drain's lines of the run name one end event")
	for _, call := range drainCalls {
		assert.Equal(t, "Bearer "+drainToken, call.Header.Get("Authorization"), "the drain is called with its credential")
	}
	assert.Equal(t, 1, clickhouseRows(), "the export writes the run once")

	token, _ := runToken.Load().(string)
	require.NotEmpty(t, token)
	secrets := map[string]string{
		"the endpoint signing secret":     endpointSecret,
		"the subscription signing secret": subscriptionSecret,
		"the channel secret":              channelSecret,
		"the drain credential":            drainToken,
		"the API key":                     key.Key,
		"the run token":                   token,
		"the internal secret":             j.InternalSecret(),
	}
	sinks := map[string][][]byte{"the stream": streamValues}
	for what, calls := range map[string][]customerCall{"the webhook": hookCalls, "the channel": channelCalls, "the drain": drainCalls} {
		for _, call := range calls {
			sinks[what] = append(sinks[what], call.Body)
		}
	}
	for sink, bodies := range sinks {
		for _, body := range bodies {
			for what, secret := range secrets {
				assert.NotContains(t, string(body), secret, "%s carries %s", sink, what)
			}
		}
	}
}
