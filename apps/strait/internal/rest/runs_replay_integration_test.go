//go:build integration

package rest

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// TestRunsReplay_REST578 replays an ended run of each kind from each start its kind has.
func TestRunsReplay_REST578(t *testing.T) {
	k := newKindRuns(t)
	for kind, live := range allRunKinds {
		starts := []string{`{"from":"start"}`}
		if kind == domain.RunKindPipeline {
			starts = append(starts, `{"from":"unfinished"}`, `{"from":"step","step":"second"}`)
		}
		for _, status := range append(finalRunStatuses, domain.RunStateCanceled) {
			if !endsIn(kind, status) {
				continue
			}
			for _, from := range starts {
				t.Run("RUNS-176 a "+string(status)+" "+string(kind)+" run "+from, func(t *testing.T) {
					original := k.run(t, kind)
					k.exec(t, `UPDATE pipeline_step_runs SET status = 'completed', output = '{"ok":true}', started_at = now(),
						finished_at = now() WHERE pipeline_run_id = $1 AND step_ref = 'first'`, original)
					k.put(t, original, status)
					var before, after string
					row := func(to *string) {
						require.NoError(t, k.db.Pool.QueryRow(t.Context(), `SELECT r::text FROM runs r WHERE id = $1`, original).Scan(to))
					}
					row(&before)

					replay := runOf(t, k.post("/v2/runs/"+original+"/replay", from), http.StatusCreated)

					assert.NotEqual(t, original, replay.ID)
					assert.Equal(t, kind, replay.Kind)
					assert.Equal(t, live, replay.Status)
					require.NotNil(t, replay.ReplayOfRunID)
					assert.Equal(t, original, *replay.ReplayOfRunID)
					row(&after)
					assert.Equal(t, before, after, "the old run does not change")
					assert.Equal(t, 1, k.replaysOf(t, original))
				})
			}
		}
	}
}

func TestRunsReplay_RUNS175(t *testing.T) {
	k := newKindRuns(t)
	replay := func(t *testing.T, version int) (*httptest.ResponseRecorder, string) {
		t.Helper()
		original := k.ended(t, domain.RunKindJob, domain.RunStateFailed)
		return k.post("/v2/runs/"+original+"/replay", `{"from":"start","version":`+strconv.Itoa(version)+`}`), original
	}
	old := k.ended(t, domain.RunKindJob, domain.RunStateFailed)
	rec := k.internal(http.MethodPatch, "/v2/jobs/"+k.job.ID, k.project, `{"timeout_secs":77}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	newer := k.job.Version + 1

	made := runOf(t, k.post("/v2/runs/"+old+"/replay", `{"from":"start","version":`+strconv.Itoa(newer)+`}`), http.StatusCreated)
	assert.Equal(t, newer, made.Target.Version, "the replay runs the version that was asked for")
	same := runOf(t, k.post("/v2/runs/"+old+"/replay", `{"from":"start"}`), http.StatusCreated)
	assert.Equal(t, k.job.Version, same.Target.Version, "without one it runs the version of the original")

	missing, original := replay(t, 99)
	assertRefused(t, missing, http.StatusNotFound, ErrorCodeNotFound)
	assert.Zero(t, k.replaysOf(t, original))
	k.exec(t, `UPDATE runs SET job_version = $2 WHERE id = $1`, original, newer)
	older := k.post("/v2/runs/"+original+"/replay", `{"from":"start","version":`+strconv.Itoa(k.job.Version)+`}`)
	assertRefused(t, older, http.StatusBadRequest, ErrorCodeBadRequest)
	assert.Zero(t, k.replaysOf(t, original), "a version before that of the run is refused")
}

// TestRunsReplay_REST579 asks for a replay of runs that have not ended.
func TestRunsReplay_REST579(t *testing.T) {
	k := newKindRuns(t)
	for kind := range allRunKinds {
		statuses := []domain.RunStateName{domain.RunStateRunning, domain.RunStatePaused}
		if kind != domain.RunKindPipeline {
			statuses = append(statuses, domain.RunStateQueued, domain.RunStateWaiting)
		}
		for _, status := range statuses {
			t.Run(string(kind)+" "+string(status), func(t *testing.T) {
				id := k.run(t, kind)
				k.put(t, id, status)

				refused := assertRefused(t, k.post("/v2/runs/"+id+"/replay", `{"from":"start"}`), http.StatusConflict, ErrorCodeInvalidRunStatus)

				assert.Equal(t, string(status), refused.RunStatus)
				assert.Equal(t, "replay", refused.Operation)
				assert.Zero(t, k.replaysOf(t, id))
			})
		}
	}
}

// TestRunsReplay_REST580 replays one dead letter twice. A pipeline run never ends as a dead letter.
func TestRunsReplay_REST580(t *testing.T) {
	k := newKindRuns(t)
	for _, kind := range []domain.RunKind{domain.RunKindJob, domain.RunKindWorkflow} {
		t.Run(string(kind)+" one after the other", func(t *testing.T) {
			letter := k.ended(t, kind, domain.RunStateDeadLetter)
			first := runOf(t, k.post("/v2/runs/"+letter+"/replay", `{"from":"start"}`), http.StatusCreated)

			second := assertRefused(t, k.post("/v2/runs/"+letter+"/replay", `{"from":"start"}`), http.StatusConflict, ErrorCodeConflict)

			assert.Equal(t, first.ID, second.ReplayRunID, "the answer names the first replay")
			bulk := k.replayAll(t, k.project, letter)
			assert.Equal(t, "skipped", bulk.Results[0].Status)
			assert.Equal(t, first.ID, bulk.Results[0].ReplayRunID)
			assert.Equal(t, 1, k.replaysOf(t, letter))
		})

		t.Run(string(kind)+" at once", func(t *testing.T) {
			letter := k.ended(t, kind, domain.RunStateDeadLetter)
			answers := make([]*httptest.ResponseRecorder, 4)
			group := tasks.New(t)
			for i := range answers {
				group.Go(func() { answers[i] = k.post("/v2/runs/"+letter+"/replay", `{"from":"start"}`) })
			}
			group.Wait()

			slices.SortFunc(answers, func(a, b *httptest.ResponseRecorder) int { return a.Code - b.Code })
			made := runOf(t, answers[0], http.StatusCreated)
			for _, refused := range answers[1:] {
				assert.Equal(t, made.ID, assertRefused(t, refused, http.StatusConflict, ErrorCodeConflict).ReplayRunID)
			}
			assert.Equal(t, 1, k.replaysOf(t, letter))
		})
	}
}

// TestRunsReplay_PROJ037 archives the environment of a job and asks for a replay of a run of it.
func TestRunsReplay_PROJ037(t *testing.T) {
	k := newKindRuns(t)
	environment := k.environment(t, "archived")
	k.exec(t, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, k.job.ID, environment)
	failed := k.ended(t, domain.RunKindJob, domain.RunStateFailed)
	k.exec(t, `UPDATE runs SET environment_id = $2 WHERE id = $1`, failed, environment)
	rec := k.post("/v2/environments/"+environment+"/archive", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	assertRefused(t, k.post("/v2/runs/"+failed+"/replay", `{"from":"start"}`), http.StatusConflict, ErrorCodeConflict)

	assert.Zero(t, k.replaysOf(t, failed))
	assertRefused(t, k.post("/v2/runs/"+domain.NewIDString()+"/replay", `{"from":"start"}`), http.StatusNotFound, ErrorCodeNotFound)
}
