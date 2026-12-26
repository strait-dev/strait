//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// jsonb refuses some valid JSON: a NUL, half of a surrogate pair, a number without end. The answer of an
// HTTP endpoint with one fails its attempt at once and says why, as the answer of a worker does (WRK-211).
func TestAnHTTPAnswerThatCannotBeStoredFailsTheAttempt(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	answers := map[string]struct{ body, why string }{
		"a NUL escape in a JSON result": {`{"text":"a\u0000b"}`, "NUL character"},
		"a NUL byte in a text result":   {"a\x00b", "NUL character"},
		"half of a surrogate pair":      {`{"text":"\ud800"}`, "surrogate pair"},
		"a number jsonb cannot hold":    {`{"n":1e999999}`, "a number that is too large"},
	}
	endpoint := func(t *testing.T, code int, body string) string {
		t.Helper()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	execute := func(t *testing.T, job *domain.Job) *domain.JobRun {
		t.Helper()
		st := store.New(env.DB.Pool)
		run, err := st.GetRun(ctx, dequeuedRun(t, env, job).ID)
		require.NoError(t, err)
		newDispatchNode(t, env, loopbackHTTPClient()).ExecuteForTest(ctx, run)
		run, err = st.GetRun(ctx, run.ID)
		require.NoError(t, err)
		return run
	}

	for name, answer := range answers {
		t.Run("DISP-004 "+name, func(t *testing.T) {
			mustCleanEnv(t, ctx)
			job := newSingleAttemptJob(t, env, store.New(env.DB.Pool), testutil.ID("project-nul"), endpoint(t, http.StatusOK, answer.body))

			run := execute(t, job)

			assert.Equal(t, domain.RunStateDeadLetter, run.Status)
			assert.Equal(t, domain.FailureReasonJobError, run.FailureReason)
			assert.Contains(t, run.Error, "the answer cannot be stored")
			assert.Contains(t, run.Error, answer.why)
			assert.Empty(t, run.Result)
		})
	}

	t.Run("DISP-180 the attempt is retried while the run has attempts left", func(t *testing.T) {
		mustCleanEnv(t, ctx)
		job := mustCreateJob(t, ctx, store.New(env.DB.Pool), testutil.ID("project-nul"), endpoint(t, http.StatusOK, `"\u0000"`))

		run := execute(t, job)

		assert.Equal(t, domain.RunStateQueued, run.Status)
		assert.Equal(t, 2, run.Attempt)
		assert.Contains(t, run.Error, "the answer cannot be stored")
	})

	t.Run("DISP-181 an answer of the fallback endpoint", func(t *testing.T) {
		mustCleanEnv(t, ctx)
		job := &domain.Job{
			ID: newID(), ProjectID: testutil.ID("project-nul"), Name: "fallback", Slug: "fallback",
			EndpointURL:         endpoint(t, http.StatusTooManyRequests, "busy"),
			FallbackEndpointURL: endpoint(t, http.StatusOK, `"\u0000"`),
			MaxAttempts:         1, TimeoutSecs: 30, Enabled: true, EndpointSigningSecret: integrationSigningValue,
		}
		require.NoError(t, store.New(env.DB.Pool).CreateJob(ctx, job))

		run := execute(t, job)

		assert.Equal(t, domain.RunStateDeadLetter, run.Status)
		assert.Equal(t, domain.FailureReasonJobError, run.FailureReason)
		assert.Contains(t, run.Error, "the answer cannot be stored")
	})

	t.Run("DISP-182 runs that finish beside it keep their results", func(t *testing.T) {
		mustCleanEnv(t, ctx)
		st := store.New(env.DB.Pool)
		project := testutil.ID("project-nul")
		exec := newDispatchNode(t, env, loopbackHTTPClient())
		good, bad := endpoint(t, http.StatusOK, `{"ok":true}`), endpoint(t, http.StatusOK, `"\u0000"`)
		want := map[string]domain.RunStateName{}
		group := tasks.New(t)
		for i := range 6 {
			url, state := good, domain.RunStateCompleted
			if i == 2 {
				url, state = bad, domain.RunStateDeadLetter
			}
			run, err := st.GetRun(ctx, dequeuedRun(t, env, newSingleAttemptJob(t, env, st, project, url)).ID)
			require.NoError(t, err)
			want[run.ID] = state
			group.Go(func() { exec.ExecuteForTest(ctx, run) })
		}
		group.Wait()

		got := map[string]domain.RunStateName{}
		for id := range want {
			got[id] = runStatus(t, st, id)
		}
		assert.Equal(t, want, got)
	})

	t.Run("DISP-183 a value that only the database refuses fails the attempt too", func(t *testing.T) {
		mustCleanEnv(t, ctx)
		st := store.New(env.DB.Pool)
		job := newSingleAttemptJob(t, env, st, testutil.ID("project-nul"), endpoint(t, http.StatusOK, `{"ok":true}`))
		_, err := env.DB.Pool.Exec(ctx, `
			CREATE FUNCTION refuse_result() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF NEW.result IS NOT NULL THEN
					RAISE EXCEPTION 'refused' USING ERRCODE = '22P05';
				END IF;
				RETURN NEW;
			END $$;
			CREATE TRIGGER refuse_result BEFORE UPDATE ON runs FOR EACH ROW EXECUTE FUNCTION refuse_result()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := env.DB.Pool.Exec(context.Background(), `DROP FUNCTION refuse_result() CASCADE`)
			require.NoError(t, err)
		})

		run := execute(t, job)

		assert.Equal(t, domain.RunStateDeadLetter, run.Status)
		assert.Equal(t, domain.FailureReasonJobError, run.FailureReason)
		assert.Contains(t, run.Error, "the answer cannot be stored: the database refused it")
		assert.NotContains(t, run.Error, "SQLSTATE")
	})
}
