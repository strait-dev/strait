package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestRunsInvalidRetryPolicyIsRejected(t *testing.T) {
	t.Parallel()

	const base = `"project_id":"proj-1","name":"Test Job","slug":"test-job","endpoint_url":"https://example.com/webhook"`

	cases := []struct {
		name string
		body string
	}{
		{"a negative delay", `{` + base + `,"retry_strategy":"custom","retry_delays_secs":[-5,10]}`},
		{"a zero delay", `{` + base + `,"retry_strategy":"custom","retry_delays_secs":[0,10]}`},
		{"a negative max attempts", `{` + base + `,"max_attempts":-1}`},
		{"more max attempts than the cap", `{` + base + `,"max_attempts":101}`},
		{"a function as the strategy", `{` + base + `,"retry_strategy":"function(){return 1}"}`},
		{"an unknown strategy name", `{` + base + `,"retry_strategy":"banana"}`},
		{"a string where a number belongs", `{` + base + `,"max_attempts":"many"}`},
		{"a huge retry priority boost", `{` + base + `,"retry_priority_boost":1000000}`},
		{"a negative time to give up after", `{` + base + `,"retry_policy":{"give_up_after_secs":-1}}`},
		{"a window that is not cron", `{` + base + `,"retry_policy":{"window_cron":"at night"}}`},
		{"a window that never opens", `{` + base + `,"retry_policy":{"window_cron":"* * 30 2 *"}}`},
		{"a window in an unknown zone", `{` + base + `,"retry_policy":{"window_cron":"* 2 * * *","window_timezone":"Mars/Base"}}`},
		{"a zone without a window", `{` + base + `,"retry_policy":{"window_timezone":"Europe/Paris"}}`},
	}

	for _, tc := range cases {
		t.Run("RUNS-108 "+tc.name, func(t *testing.T) {
			t.Parallel()
			var created atomic.Int32
			ms := &APIStoreMock{
				CreateJobFunc: func(_ context.Context, _ *domain.Job) error {
					created.Add(1)
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs", tc.body))

			assert.GreaterOrEqual(t, w.Code, http.StatusBadRequest, "body: %s", w.Body.String())
			assert.Less(t, w.Code, http.StatusInternalServerError, "body: %s", w.Body.String())
			assert.Zero(t, created.Load(), "the engine never stores an unchecked policy")
		})
	}

	t.Run("RUNS-108 a policy with an unknown key is refused", func(t *testing.T) {
		t.Parallel()
		// The mock has no write function, so a write fails the test.
		srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs", `{`+base+`,"retry_policy":{"max":9999}}`))
		require.Equal(t, http.StatusUnprocessableEntity, w.Code, "body: %s", w.Body.String())
	})

	t.Run("RUNS-108 a zero max attempts never reaches the engine", func(t *testing.T) {
		t.Parallel()
		var stored *domain.Job
		ms := &APIStoreMock{
			CreateJobFunc: func(_ context.Context, j *domain.Job) error {
				stored = j
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs", `{`+base+`,"max_attempts":0}`))
		require.Equal(t, http.StatusCreated, w.Code, "body: %s", w.Body.String())
		require.NotNil(t, stored)
		assert.Equal(t, 3, stored.MaxAttempts, "a zero max is replaced by the default, never stored as zero")
	})

	t.Run("RUNS-108 a valid policy is stored", func(t *testing.T) {
		t.Parallel()
		var stored *domain.Job
		ms := &APIStoreMock{
			CreateJobFunc: func(_ context.Context, j *domain.Job) error {
				stored = j
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs",
			`{`+base+`,"max_attempts":5,"retry_strategy":"custom","retry_delays_secs":[5,10,30]}`))
		require.Equal(t, http.StatusCreated, w.Code, "body: %s", w.Body.String())
		require.NotNil(t, stored)
		assert.Equal(t, 5, stored.MaxAttempts)
		assert.Equal(t, "custom", stored.RetryStrategy)
		assert.Equal(t, []int{5, 10, 30}, stored.RetryDelaysSecs)
	})
	t.Run("RUNS-105 every rule of a policy is stored as data", func(t *testing.T) {
		t.Parallel()
		var stored *domain.Job
		ms := &APIStoreMock{CreateJobFunc: func(_ context.Context, j *domain.Job) error {
			stored = j
			return nil
		}}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs", `{`+base+`,"retry_policy":{"backoff":"linear",`+
			`"initial_delay_secs":5,"max_delay_secs":60,"jitter_pct":0,"give_up_after_secs":3600,`+
			`"window_cron":"* 2-4 * * *","window_timezone":"Europe/Paris"}}`))
		require.Equal(t, http.StatusCreated, w.Code, "body: %s", w.Body.String())
		require.NotNil(t, stored)
		assert.Equal(t, &domain.RetryPolicy{
			Backoff: domain.RetryBackoffLinear, InitialDelaySecs: 5, MaxDelaySecs: 60, JitterPct: new(0),
			GiveUpAfterSecs: 3600, WindowCron: "* 2-4 * * *", WindowTimezone: "Europe/Paris",
		}, stored.RetryPolicy)
	})
}
