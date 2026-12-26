package logdrain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type vendorRequest struct {
	header http.Header
	body   string
}

// fakeVendor is an intake that takes requests and answers as the test says.
type fakeVendor struct {
	*httptest.Server

	mu       sync.Mutex
	requests []vendorRequest
}

func newFakeVendor(t *testing.T, answer func(call int) int) *fakeVendor {
	t.Helper()
	v := &fakeVendor{}
	v.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		v.mu.Lock()
		v.requests = append(v.requests, vendorRequest{header: r.Header.Clone(), body: string(body)})
		call := len(v.requests)
		v.mu.Unlock()
		if answer != nil {
			w.WriteHeader(answer(call))
		}
	}))
	t.Cleanup(v.Close)
	return v
}

func (v *fakeVendor) received() []vendorRequest {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]vendorRequest(nil), v.requests...)
}

func vendorLines(n int, message string, at time.Time) []domain.LogDrainEvent {
	return lo.Times(n, func(i int) domain.LogDrainEvent {
		return domain.LogDrainEvent{EventVersion: 1, Event: domain.RunEvent{
			ID: fmt.Sprintf("line-%05d", i), RunID: "run-1", Type: domain.EventLog, Level: "error", Message: message, CreatedAt: at,
		}}
	})
}

func datadogIDs(t *testing.T, body string) []string {
	t.Helper()
	var logs []struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &logs))
	return lo.Map(logs, func(l struct {
		ID string `json:"id"`
	}, _ int,
	) string {
		return l.ID
	})
}

func lineIDs(batch []domain.LogDrainEvent) []string {
	return lo.Map(batch, func(e domain.LogDrainEvent, _ int) string { return e.Event.ID })
}

func TestDatadogDrain(t *testing.T) {
	t.Parallel()
	drain := func(v *fakeVendor) *domain.LogDrain {
		return &domain.LogDrain{
			ID: "drain-1", EndpointURL: v.URL, DrainType: domain.LogDrainTypeDatadog,
			AuthType: domain.LogDrainAuthToken, AuthConfig: map[string]string{"token": "dd-secret"},
		}
	}

	t.Run("EVT-192 a line has the fields Datadog reads and the key is in its header", func(t *testing.T) {
		t.Parallel()
		v := newFakeVendor(t, func(int) int { return http.StatusAccepted })
		eventID := uuid.Must(uuid.NewV7()).String()
		at := time.Now().Add(-time.Minute).UTC().Truncate(time.Microsecond)
		batch := []domain.LogDrainEvent{
			{EventID: eventID, EventSeq: 42, EventVersion: 1, Event: domain.RunEvent{
				ID: "line-1", RunID: "run-1", Type: domain.EventLog, Level: "warn", Message: "slow", Data: json.RawMessage(`{"ms":12}`), CreatedAt: at,
			}},
			{EventVersion: 1, Event: domain.RunEvent{ID: "line-2", RunID: "run-1", Type: domain.EventLog, CreatedAt: at}},
		}

		require.NoError(t, newTestService().DrainBatch(context.Background(), drain(v), batch))

		got := v.received()
		require.Len(t, got, 1)
		stamp := at.Format(time.RFC3339Nano)
		assert.JSONEq(t, `[
			{"ddsource":"strait","service":"strait","status":"warn","message":"slow","timestamp":"`+stamp+`","id":"line-1","run_id":"run-1",
			 "type":"log","data":{"ms":12},"created_at":"`+stamp+`","event_id":"`+domain.PublicEventID(eventID)+`","seq":42,"version":1},
			{"ddsource":"strait","service":"strait","status":"info","message":"log","timestamp":"`+stamp+`","id":"line-2","run_id":"run-1",
			 "type":"log","created_at":"`+stamp+`","version":1}]`, got[0].body)
		assert.Equal(t, "dd-secret", got[0].header.Get(datadogKeyHeader))
		assert.Equal(t, "application/json", got[0].header.Get("Content-Type"))
		assert.Empty(t, got[0].header.Get("Authorization"))
		assert.NotEmpty(t, got[0].header.Get("Idempotency-Key"))
		assert.NotContains(t, got[0].body, "dd-secret")
	})

	t.Run("EVT-192 a line Datadog would drop for its age arrives with the time of arrival", func(t *testing.T) {
		t.Parallel()
		v := newFakeVendor(t, nil)
		old := time.Now().Add(-3 * 24 * time.Hour).UTC()

		require.NoError(t, newTestService().DrainBatch(context.Background(), drain(v), vendorLines(1, "late", old)))

		body := v.received()[0].body
		assert.NotContains(t, body, `"timestamp"`)
		assert.Contains(t, body, `"created_at":"`+old.Format(time.RFC3339Nano)+`"`)
	})

	t.Run("EVT-192 a run over 1,000 entries is cut into requests Datadog takes, and a repeat has the same tokens", func(t *testing.T) {
		t.Parallel()
		v := newFakeVendor(t, func(call int) int {
			if call == 2 {
				return http.StatusServiceUnavailable
			}
			return http.StatusAccepted
		})
		batch := vendorLines(2001, "x", time.Now())

		require.Error(t, newTestService().DrainBatch(context.Background(), drain(v), batch), "a part was refused")
		require.NoError(t, newTestService().DrainBatch(context.Background(), drain(v), batch))

		got := v.received()
		require.Len(t, got, 5, "two requests, then the three of the repeat")
		repeat := got[2:]
		assert.Equal(t, lineIDs(batch), lo.FlatMap(repeat, func(r vendorRequest, _ int) []string { return datadogIDs(t, r.body) }))
		assert.Len(t, datadogIDs(t, repeat[0].body), 1000)
		token := func(r vendorRequest) string { return r.header.Get("Idempotency-Key") }
		assert.Equal(t, []string{token(got[0]), token(got[1])}, []string{token(repeat[0]), token(repeat[1])})
		assert.Len(t, lo.UniqBy(repeat, token), 3, "two requests share a token")
	})

	t.Run("EVT-192 large lines are cut under 5 MB and one over it goes alone", func(t *testing.T) {
		t.Parallel()
		v := newFakeVendor(t, nil)
		batch := vendorLines(6, strings.Repeat("a", 1_000_000), time.Now())
		batch[2].Event.Message = strings.Repeat("b", 5_000_000)

		require.NoError(t, newTestService().DrainBatch(context.Background(), drain(v), batch))

		sizes := lo.Map(v.received(), func(r vendorRequest, _ int) int { return len(datadogIDs(t, r.body)) })
		assert.Equal(t, []int{2, 1, 3}, sizes)
	})

	t.Run("EVT-192 a drain with its own headers keeps them", func(t *testing.T) {
		t.Parallel()
		v := newFakeVendor(t, nil)
		own := drain(v)
		own.AuthType, own.AuthConfig = "header", map[string]string{"DD-API-KEY": "own"}

		require.NoError(t, newTestService().DrainBatch(context.Background(), own, vendorLines(1, "x", time.Now())))

		assert.Equal(t, "own", v.received()[0].header.Get(datadogKeyHeader))
	})
}

func TestSplunkDrain(t *testing.T) {
	t.Parallel()
	drain := func(v *fakeVendor) *domain.LogDrain {
		return &domain.LogDrain{
			ID: "0190a0b0-0000-7000-8000-000000000001", EndpointURL: v.URL, DrainType: domain.LogDrainTypeSplunk,
			AuthType: domain.LogDrainAuthToken, AuthConfig: map[string]string{"token": "hec-secret"},
		}
	}

	t.Run("EVT-193 each line is an envelope after the other and the token is Splunk's", func(t *testing.T) {
		t.Parallel()
		v := newFakeVendor(t, nil)
		at := time.Date(2026, 3, 4, 5, 6, 7, 89_000_000, time.UTC)

		require.NoError(t, newTestService().DrainBatch(context.Background(), drain(v), vendorLines(2, "boom", at)))

		got := v.received()
		require.Len(t, got, 1)
		envelope := func(id string) string {
			return `{"time":1772600767.089000,"source":"strait","sourcetype":"strait:run_event","event":{"id":"` + id +
				`","run_id":"run-1","type":"log","level":"error","message":"boom","created_at":"2026-03-04T05:06:07.089Z","version":1}}`
		}
		assert.Equal(t, envelope("line-00000")+"\n"+envelope("line-00001"), got[0].body)
		assert.Equal(t, "Splunk hec-secret", got[0].header.Get("Authorization"))
		assert.Equal(t, "0190a0b0-0000-7000-8000-000000000001", got[0].header.Get("X-Splunk-Request-Channel"))
		assert.NotContains(t, got[0].body, "hec-secret")
	})

	t.Run("EVT-193 a batch over 1 MB is cut and every line arrives once", func(t *testing.T) {
		t.Parallel()
		v := newFakeVendor(t, nil)
		batch := vendorLines(9, strings.Repeat("a", 300_000), time.Now())

		require.NoError(t, newTestService().DrainBatch(context.Background(), drain(v), batch))

		var ids []string
		for _, request := range v.received() {
			assert.LessOrEqual(t, len(request.body), 1_000_000)
			decoder := json.NewDecoder(strings.NewReader(request.body))
			for decoder.More() {
				var envelope struct {
					Event domain.RunEvent `json:"event"`
				}
				require.NoError(t, decoder.Decode(&envelope))
				ids = append(ids, envelope.Event.ID)
			}
		}
		assert.Equal(t, lineIDs(batch), ids)
	})

	t.Run("EVT-193 a drain of an unknown type keeps the generic shape", func(t *testing.T) {
		t.Parallel()
		v := newFakeVendor(t, nil)
		unknown := drain(v)
		unknown.DrainType = "other"

		require.NoError(t, newTestService().DrainBatch(context.Background(), unknown, vendorLines(1, "x", time.Now())))

		var lines []domain.RunEvent
		require.NoError(t, json.Unmarshal([]byte(v.received()[0].body), &lines))
		assert.Empty(t, v.received()[0].header.Get("Authorization"))
	})
}

func TestDrainHealth(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T, status int) (*memoryStore, *Worker, *fakeVendor) {
		t.Helper()
		v := newFakeVendor(t, func(int) int { return status })
		m := newMemoryStore(testDrain("d", "p", v.URL))
		m.feedRuns("p", 1)
		return m, NewWorker(m, newTestService(), time.Second), v
	}

	for name, tc := range map[string]struct {
		status int
		want   domain.LogDrainAnswer
	}{
		"EVT-197 an accepted batch ends the time of failing":              {200, domain.LogDrainAnswer{Verdict: domain.LogDrainAccepted}},
		"EVT-197 an endpoint that is down is failing":                     {503, domain.LogDrainAnswer{Verdict: domain.LogDrainFailed, Error: "the endpoint answered 503"}},
		"EVT-197 an endpoint that refuses the credential is failing":      {403, domain.LogDrainAnswer{Verdict: domain.LogDrainFailed, Error: "the endpoint answered 403"}},
		"EVT-197 a refusal of the content says nothing of the connection": {400, domain.LogDrainAnswer{Verdict: domain.LogDrainRefusedContent, Error: "the endpoint answered 400"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m, w, _ := setup(t, tc.status)
			drainDue(t, w)
			require.Len(t, m.answers, 1)
			assert.Equal(t, tc.want, m.answers[0])
			assert.Empty(t, m.stops)
		})
	}

	for _, status := range []int{503, 500, 403} {
		t.Run(fmt.Sprintf("EVT-197 a drain that failed for 7 days stops on a %d and keeps its batch", status), func(t *testing.T) {
			t.Parallel()
			m, w, v := setup(t, status)
			m.failingFor["d"] = 7 * 24 * time.Hour
			drainDue(t, w)
			m.makeDue()
			drainDue(t, w)

			require.Len(t, m.stops, 1)
			assert.Equal(t, status, m.stops[0].StatusCode)
			assert.Equal(t, fmt.Sprintf("the endpoint answered %d", status), m.stops[0].Error)
			assert.Equal(t, int64(1), m.stops[0].UpTo)
			assert.Zero(t, m.cursor("d").last, "the stop passed a run")
			assert.Empty(t, m.dead, "the stop gave up on a run")
			assert.Len(t, v.received(), 1, "a stopped drain was sent for")
		})
	}

	t.Run("EVT-197 a drain that failed for less goes on, and a stop needs a failed send", func(t *testing.T) {
		t.Parallel()
		m, w, _ := setup(t, 503)
		m.failingFor["d"] = 7*24*time.Hour - time.Second
		drainDue(t, w)
		assert.Empty(t, m.stops)
		for _, status := range []int{200, 400} {
			m, w, _ := setup(t, status)
			m.failingFor["d"] = 30 * 24 * time.Hour
			drainDue(t, w)
			assert.Empty(t, m.stops, "stopped on a %d", status)
			assert.Equal(t, int64(1), m.cursor("d").last)
		}
	})

	t.Run("EVT-197 a stop that cannot be recorded leaves the drain on", func(t *testing.T) {
		t.Parallel()
		m, w, _ := setup(t, 403)
		m.failingFor["d"], m.fail["stop"] = 8*24*time.Hour, errors.New("no database")
		// A 403 is otherwise given up on at once, which must be told too.
		m.fail["record"] = errors.New("no database")
		drainDue(t, w)
		assert.True(t, m.drains[0].Enabled)
		assert.Zero(t, m.cursor("d").last)
		assert.Equal(t, []time.Duration{time.Second}, m.delays)
	})

	t.Run("EVT-199 an overdue batch is dropped without a request", func(t *testing.T) {
		t.Parallel()
		m, w, v := setup(t, 200)
		m.overdue["d"] = true
		drainDue(t, w)
		assert.Equal(t, []int64{1}, m.drops)
		assert.Empty(t, v.received())
	})

	t.Run("EVT-199 a drop that cannot be recorded passes nothing", func(t *testing.T) {
		t.Parallel()
		m, w, v := setup(t, 200)
		m.overdue["d"], m.fail["drop"] = true, errors.New("no database")
		drainDue(t, w)
		assert.Zero(t, m.cursor("d").last)
		assert.Equal(t, []domain.LogDrainAnswer{{}}, m.answers, "a fault of Strait was held against the endpoint")
		assert.Empty(t, v.received())
	})
}

// The error a project reads must not tell what a name resolves to inside the operator's network.
func TestPublicReasonNamesNoAddress(t *testing.T) {
	t.Parallel()
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// The server sees the client leave only once the body is read.
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	t.Cleanup(hung.Close)
	guarded := newTestService()
	guarded.validate = func(context.Context, string) error { return errors.New("resolves to 10.1.2.3") }

	for name, tc := range map[string]struct {
		within  time.Duration
		service *Service
		url     string
		want    string
	}{
		"EVT-197 connection refused": {time.Minute, newTestService(), closed.URL, "could not connect to the endpoint"},
		"EVT-197 no answer":          {50 * time.Millisecond, newTestService(), hung.URL, "the endpoint did not answer in time"},
		"EVT-197 address refused":    {time.Minute, guarded, closed.URL, "the address of the endpoint does not resolve or is not allowed"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), tc.within)
			defer cancel()
			err := tc.service.DrainBatch(ctx, &domain.LogDrain{ID: "d", EndpointURL: tc.url + "?key=secret"}, vendorLines(1, "x", time.Now()))
			require.Error(t, err)
			assert.Equal(t, tc.want, publicReason(err))
		})
	}
}
