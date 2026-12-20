//go:build integration

package rest

import (
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// TestRunsBulk_REST568 sends two bulk requests for the same runs of every kind, in opposite order and at once.
func TestRunsBulk_REST568(t *testing.T) {
	k := newKindRuns(t)
	const rounds, ofEach = 3, 4
	logs := captureRunsLogs(t)
	// both sends the request for the ids and for the ids in the other order.
	both := func(t *testing.T, path string, ids []string, body map[string]any) [2]*httptest.ResponseRecorder {
		t.Helper()
		backward := slices.Clone(ids)
		slices.Reverse(backward)
		var answers [2]*httptest.ResponseRecorder
		group := tasks.New(t)
		for i, named := range [][]string{ids, backward} {
			send := k.sendJSON(t, path, k.project, lo.Assign(body, map[string]any{"run_ids": named}))
			group.Go(func() { answers[i] = send() })
		}
		group.Wait()
		return answers
	}

	for range rounds {
		var live, ended []string
		for range ofEach {
			pipeline := k.run(t, domain.RunKindPipeline)
			live = append(live, k.run(t, domain.RunKindJob), pipeline, k.run(t, domain.RunKindWorkflow))
			ended = append(ended, k.ended(t, domain.RunKindJob, domain.RunStateDeadLetter),
				k.ended(t, domain.RunKindPipeline, domain.RunStateTimedOut), k.ended(t, domain.RunKindWorkflow, domain.RunStateDeadLetter))
		}

		canceled := 0
		for _, rec := range both(t, "/v2/runs/bulk-cancel", live, nil) {
			answer := answered[BulkCancelResponse](t, rec, 200)
			assert.Len(t, answer.Results, len(live))
			assert.Zero(t, answer.Failed, rec.Body.String())
			canceled += answer.Canceled
		}
		assert.Equal(t, len(live), canceled, "each run is canceled by one of the two")
		for _, id := range live {
			assert.Equal(t, domain.RunStateCanceled, k.state(t, id))
		}

		for _, rec := range both(t, "/v2/runs/bulk-replay", ended, map[string]any{"from": "start"}) {
			answer := answered[BulkReplayResponse](t, rec, 200)
			assert.Len(t, answer.Results, len(ended))
			assert.Zero(t, answer.Failed, rec.Body.String())
			for _, result := range answer.Results {
				assert.NotEmpty(t, result.ReplayRunID, "each result names the replay")
			}
		}
		for i, id := range ended {
			want := 1
			if i%3 == 1 {
				want = 2 // A pipeline run that timed out is no dead letter, so each request replays it.
			}
			assert.Equal(t, want, k.replaysOf(t, id))
		}
	}
	assert.NotContains(t, logs.String(), "40P01")
	assert.NotContains(t, logs.String(), "deadlock detected")
}
