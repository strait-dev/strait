//go:build integration

//nolint:revive // test helpers intentionally keep testing.TB first for assertion ergonomics.
package testutil

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/samber/lo"
)

func AssertRunStatus(tb testing.TB, ctx context.Context, s store.Store, runID string, expected domain.RunStateName) {
	tb.Helper()

	run, err := s.GetRun(ctx, runID)
	if err != nil {
		tb.Fatalf("GetRun(%q) error = %v", runID, err)
	}

	if run.Status != expected {
		tb.Fatalf("run %q status = %q, want %q", runID, run.Status, expected)
	}
}

func AssertRunCompleted(tb testing.TB, ctx context.Context, s store.Store, runID string) {
	tb.Helper()
	AssertRunStatus(tb, ctx, s, runID, domain.RunStateCompleted)
}

func AssertRunFailed(tb testing.TB, ctx context.Context, s store.Store, runID string) {
	tb.Helper()
	AssertRunStatus(tb, ctx, s, runID, domain.RunStateFailed)
}

func WaitForStatus(tb testing.TB, ctx context.Context, s store.Store, runID string, status domain.RunStateName, timeout time.Duration) *domain.JobRun {
	tb.Helper()

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		run, err := s.GetRun(ctx, runID)
		if err == nil && run.Status == status {
			return run
		}

		select {
		case <-ctx.Done():
			tb.Fatalf("WaitForStatus(%q) canceled waiting for %q: %v", runID, status, ctx.Err())
		case <-deadline.C:
			if err != nil {
				tb.Fatalf("WaitForStatus(%q) timed out after %s waiting for %q; last GetRun error: %v", runID, timeout, status, err)
			}
			tb.Fatalf("WaitForStatus(%q) timed out after %s: last status = %q, want %q", runID, timeout, run.Status, status)
		case <-ticker.C:
		}
	}
}

func AssertEventExists(tb testing.TB, ctx context.Context, s store.Store, runID string, eventType string) {
	tb.Helper()

	events, err := s.ListEvents(ctx, runID, 10000, nil)
	if err != nil {
		tb.Fatalf("ListEvents(%q) error = %v", runID, err)
	}

	if lo.ContainsBy(events, func(event domain.RunEvent) bool {
		return string(event.Type) == eventType
	}) {
		return
	}

	tb.Fatalf("expected event type %q for run %q, got %d events", eventType, runID, len(events))
}

func JSONEqual(tb testing.TB, a, b []byte) {
	tb.Helper()

	var va any
	if err := json.Unmarshal(a, &va); err != nil {
		tb.Fatalf("invalid JSON A: %v\nA: %s", err, string(a))
	}

	var vb any
	if err := json.Unmarshal(b, &vb); err != nil {
		tb.Fatalf("invalid JSON B: %v\nB: %s", err, string(b))
	}

	ca, err := json.Marshal(va)
	if err != nil {
		tb.Fatalf("marshal normalized JSON A: %v", err)
	}
	cb, err := json.Marshal(vb)
	if err != nil {
		tb.Fatalf("marshal normalized JSON B: %v", err)
	}

	if !bytes.Equal(ca, cb) {
		tb.Fatalf("JSON mismatch:\nA: %s\nB: %s\nNormalized A: %s\nNormalized B: %s", string(a), string(b), string(ca), string(cb))
	}
}

func AssertHTTPStatus(tb testing.TB, w *httptest.ResponseRecorder, expected int) {
	tb.Helper()

	if w.Code != expected {
		tb.Fatalf("HTTP status = %d, want %d; body: %s", w.Code, expected, w.Body.String())
	}
}
