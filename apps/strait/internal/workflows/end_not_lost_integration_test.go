//go:build integration

package workflows_test

import (
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/netfault"
	"strait/internal/workflows"
)

// completedEnd is the end of a call whose answer says that the workflow completed with output.
func completedEnd(t *testing.T, output string) workflows.CallEnd {
	t.Helper()
	outcome, err := workflows.ParseOutcome([]byte(`{"protocol":"1.0","outcome":"completed","met":0,"output":` + output + `}`))
	require.NoError(t, err)
	return workflows.CallEnd{FailureReason: domain.FailureReasonJobError, Outcome: outcome}
}

// A call that completed ends its run whatever valid JSON its output is. An output that Postgres cannot hold ends
// the run failed at once, with the reason: another call would go through the same journal and give it again.
func TestAnOutputThatCannotBeStoredEndsTheRunFailed_PROTO035_WFL260(t *testing.T) {
	s := newSelectDB(t, "workflows-flows-output")
	for name, tc := range map[string]struct{ output, why string }{
		"plain text":             {output: `"ab"`},
		"a number past a float":  {output: `1e400`},
		"the escape of a NUL":    {output: `"a\u0000b"`, why: "NUL character"},
		"half a surrogate pair":  {output: `"\ud800"`, why: "surrogate pair"},
		"a number out of range":  {output: `1e999999`, why: "a number that is too large"},
		"a NUL in an object key": {output: `{"a\u0000":1}`, why: "NUL character"},
	} {
		t.Run(name, func(t *testing.T) {
			run := s.registered(t, "")
			s.claim(t, run)
			callRun, err := s.q.GetWorkflowCallRun(t.Context(), run)
			require.NoError(t, err)

			_, err = s.engine(t, nil).End(t.Context(), s.scope(t), callRun, completedEnd(t, tc.output))

			require.NoError(t, err)
			if tc.why == "" {
				assert.Equal(t, domain.RunStateCompleted, s.state(t, run))
				return
			}
			end := s.endOf(t, run)
			assert.EqualValues(t, domain.RunStateFailed, end.state)
			assert.EqualValues(t, domain.FailureReasonNonRetryable, end.reason)
			require.NotNil(t, end.err)
			assert.Contains(t, *end.err, "the output of the workflow cannot be stored")
			assert.Contains(t, *end.err, tc.why)
			assert.Zero(t, s.openAttempts(t, run))
		})
	}
}

// The outcome of a call is only in the engine until its end commits. A connection lost before the commit costs no
// outcome, and one lost after it changes nothing more: one move, one charge.
func TestTheEndOfACallSurvivesACutDatabaseConnection_DUR460(t *testing.T) {
	const marker = "cut-connection-marker"
	s := newSelectDB(t, "workflows-end-cut")
	dsn, err := url.Parse(s.url)
	require.NoError(t, err)
	for name, tc := range map[string]struct {
		cut func(*netfault.Proxy) <-chan struct{}
		// told is the state End reports: none, when an earlier try made the move.
		told domain.RunStateName
	}{
		"before the output was read": {
			cut:  func(p *netfault.Proxy) <-chan struct{} { return p.CutRequest(marker) },
			told: domain.RunStateCompleted,
		},
		"after the commit": {cut: func(p *netfault.Proxy) <-chan struct{} { return p.CutAnswer("commit") }},
	} {
		t.Run(name, func(t *testing.T) {
			run := s.registered(t, "")
			s.claim(t, run)
			callRun, err := s.q.GetWorkflowCallRun(t.Context(), run)
			require.NoError(t, err)
			proxy, err := netfault.New(dsn.Host)
			require.NoError(t, err)
			t.Cleanup(proxy.Close)
			proxied := *dsn
			proxied.Host = proxy.Addr()
			pool, err := pgxpool.New(t.Context(), proxied.String())
			require.NoError(t, err)
			t.Cleanup(pool.Close)
			require.NoError(t, pool.Ping(t.Context()))
			engine, err := workflows.NewEngine(store.New(pool), workflows.EngineConfig{RunTokenKey: "a key of the tests, long enough"})
			require.NoError(t, err)

			happened := tc.cut(proxy)
			move, err := engine.End(t.Context(), s.scope(t), callRun, completedEnd(t, `"`+marker+`"`))

			require.NoError(t, err)
			select {
			case <-happened:
			default:
				require.Fail(t, "nothing was cut")
			}
			assert.Equal(t, tc.told, move.To)
			var state, result string
			var charges, moves int
			require.NoError(t, s.pool.QueryRow(t.Context(), `
				SELECT state, result #>> '{}',
					(SELECT count(*) FROM billing_cost_events WHERE run_id = r.id),
					(SELECT count(*) FROM event_outbox WHERE aggregate_id = r.id::text AND topic = 'run.state_changed')
				FROM runs r WHERE id = $1`, run).Scan(&state, &result, &charges, &moves))
			assert.Equal(t, "completed", state)
			assert.Equal(t, marker, result)
			assert.Equal(t, 1, charges)
			assert.Equal(t, 1, moves)
		})
	}
}
