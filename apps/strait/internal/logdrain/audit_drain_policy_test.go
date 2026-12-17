package logdrain

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// siemAnswer is how a scripted SIEM treats a request.
type siemAnswer struct {
	status int
	err    error
}

// scriptedSIEM gives every request the current answer and records when it came.
type scriptedSIEM struct {
	answer siemAnswer
	asked  []time.Time
}

func (s *scriptedSIEM) RoundTrip(req *http.Request) (*http.Response, error) {
	s.asked = append(s.asked, time.Now())
	if s.answer.err != nil {
		return nil, s.answer.err
	}
	return &http.Response{StatusCode: s.answer.status, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
}

func newScriptedDrain(siem *scriptedSIEM) *AuditSIEMDrain {
	drain := NewAuditSIEMDrain("https://siem.example.com", "tok", 1, time.Hour)
	drain.logger = slog.New(slog.DiscardHandler)
	drain.client = &http.Client{Transport: siem}
	return drain
}

func TestDUR312_WhenASIEMBatchIsSentAgain(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		answer   siemAnswer
		attempts int
		reason   string
	}{
		{"a success is sent once", siemAnswer{status: 200}, 1, ""},
		{"a 503 is sent three times", siemAnswer{status: 503}, 3, "siem_5xx_exhausted"},
		{"a transport error too", siemAnswer{err: errors.New("connection refused")}, 3, "network_error"},
		{"a 400 is final", siemAnswer{status: 400}, 1, "siem_4xx"},
		{"a 429 is final", siemAnswer{status: 429}, 1, "siem_4xx"},
		{"a deadline is final", siemAnswer{err: context.DeadlineExceeded}, 1, "network_error"},
		{"a cancel is final", siemAnswer{err: context.Canceled}, 1, "network_error"},
	} {
		t.Run("DUR-312 "+test.name, func(t *testing.T) {
			t.Parallel()
			// The waits are random, so many batches are sent to see their bounds.
			for range 50 {
				synctest.Test(t, func(t *testing.T) {
					siem := &scriptedSIEM{answer: test.answer}
					drain := newScriptedDrain(siem)
					err := drain.ForwardBatch(t.Context(), []domain.AuditEvent{{ID: "ev"}})
					require.Equal(t, test.reason, classifyForwardError(err))
					require.Len(t, siem.asked, test.attempts)
					// Full jitter around 100 and 400 ms: from nothing to twice as long.
					for i, most := range []time.Duration{200 * time.Millisecond, 800 * time.Millisecond}[:test.attempts-1] {
						require.LessOrEqual(t, siem.asked[i+1].Sub(siem.asked[i]), most)
					}
				})
			}
		})
	}
}

// siemStep is one batch. It counts once for the breaker, however often it was tried.
type siemStep struct {
	wait   time.Duration
	answer siemAnswer
	calls  int
	state  int64
}

func TestDUR312_WhenTheSIEMBreakerMoves(t *testing.T) {
	t.Parallel()
	down := siemStep{answer: siemAnswer{status: 503}, calls: 3, state: BreakerStateClosed}
	opens := siemStep{answer: siemAnswer{status: 503}, calls: 3, state: BreakerStateOpen}
	rejected := siemStep{answer: siemAnswer{status: 400}, calls: 1, state: BreakerStateClosed}
	open := []siemStep{down, down, down, down, opens}

	for _, test := range []struct {
		name  string
		steps []siemStep
	}{
		{"the fifth batch that fails opens it, and the next one is not sent", append(open[:5:5], siemStep{state: BreakerStateOpen})},
		{"a success sets the count back", []siemStep{
			down, down, down, down, {answer: siemAnswer{status: 200}, calls: 1}, down, down, down, down, opens,
		}},
		{"a batch the SIEM refuses is an answer", []siemStep{down, down, down, down, rejected, down, down, down, down, opens}},
		{"a deadline counts as a failure and is not sent again", []siemStep{
			down, down, down, down,
			{answer: siemAnswer{err: context.DeadlineExceeded}, calls: 1, state: BreakerStateOpen},
			{state: BreakerStateOpen},
		}},
		{"a cancel does not count as a failure", []siemStep{
			down, down, down, down, {answer: siemAnswer{err: context.Canceled}, calls: 1}, down, down, down, down, opens,
		}},
		{"it refuses for 30 seconds, then one success closes it", append(open[:5:5],
			siemStep{wait: 30*time.Second - 1, state: BreakerStateOpen},
			siemStep{wait: 1, answer: siemAnswer{status: 200}, calls: 1, state: BreakerStateClosed},
			down, down, down, down, opens,
		)},
		{"a probe is tried three times, and its failure opens it for 30 seconds more", append(open[:5:5],
			siemStep{wait: 30 * time.Second, answer: siemAnswer{status: 503}, calls: 3, state: BreakerStateOpen},
			siemStep{wait: 30*time.Second - 1, state: BreakerStateOpen},
			siemStep{wait: 1, answer: siemAnswer{status: 400}, calls: 1, state: BreakerStateClosed},
		)},
	} {
		t.Run("DUR-312 "+test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				siem := &scriptedSIEM{}
				drain := newScriptedDrain(siem)
				for i, step := range test.steps {
					time.Sleep(step.wait)
					siem.answer, siem.asked = step.answer, nil
					err := drain.ForwardBatch(t.Context(), []domain.AuditEvent{{ID: "ev"}})
					require.Len(t, siem.asked, step.calls, "step %d", i)
					require.Equal(t, step.state, drain.BreakerState(), "step %d", i)
					require.Equal(t, step.state != BreakerStateClosed, drain.breakerWasOpen.Load(), "step %d", i)
					if step.calls == 0 {
						assert.Equal(t, "circuit_open", classifyForwardError(err))
					}
				}
			})
		})
	}
}
