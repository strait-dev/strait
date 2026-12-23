//go:build integration

package rest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil/tasks"
)

// TestRunsReplay_REST594 sends one replay again with the same idempotency key, as a client does that lost the answer.
func TestRunsReplay_REST594(t *testing.T) {
	k := newKindRuns(t)
	send := func(apiKey, runID, key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/runs/"+runID+"/replay", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+apiKey)
		req.Header.Set("Idempotency-Key", key)
		rec := httptest.NewRecorder()
		publicidtest.Customer(k.srv).ServeHTTP(rec, req)
		return rec
	}
	const start = `{"from":"start"}`
	writer := k.keyWith(t, "", domain.PermissionRunsWrite)

	for kind := range allRunKinds {
		statuses := []domain.RunStateName{domain.RunStateCompleted}
		if kind != domain.RunKindPipeline {
			statuses = append(statuses, domain.RunStateDeadLetter)
		}
		for _, status := range statuses {
			t.Run("a "+string(status)+" "+string(kind)+" run", func(t *testing.T) {
				original := k.ended(t, kind, status)

				first := send(writer, original, "again", start)
				made := runOf(t, first, http.StatusCreated)
				repeat := send(writer, original, "again", start)

				assert.Equal(t, made.ID, runOf(t, repeat, http.StatusCreated).ID)
				assert.Equal(t, "true", repeat.Header().Get("Idempotency-Replayed"))
				assert.Equal(t, 1, k.replaysOf(t, original))
			})
		}
	}

	t.Run("at once", func(t *testing.T) {
		original := k.ended(t, domain.RunKindJob, domain.RunStateCompleted)
		answers := make([]*httptest.ResponseRecorder, 4)
		group := tasks.New(t)
		for i := range answers {
			group.Go(func() { answers[i] = send(writer, original, "at once", start) })
		}
		group.Wait()

		for _, answer := range answers {
			assert.Contains(t, []int{http.StatusCreated, http.StatusConflict}, answer.Code, answer.Body.String())
		}
		assert.Equal(t, 1, k.replaysOf(t, original))
	})

	t.Run("another key or another request", func(t *testing.T) {
		original := k.ended(t, domain.RunKindJob, domain.RunStateCompleted)
		made := runOf(t, send(writer, original, "one", start), http.StatusCreated)

		assertRefused(t, send(writer, original, "one", `{"from":"start","version":1}`), http.StatusUnprocessableEntity, ErrorCodeValidationFailed)
		assert.NotEqual(t, made.ID, runOf(t, send(writer, original, "two", start), http.StatusCreated).ID)
		assert.Equal(t, 2, k.replaysOf(t, original))
	})

	t.Run("a refused replay does not hold its key", func(t *testing.T) {
		original := k.run(t, domain.RunKindJob)
		assertRefused(t, send(writer, original, "early", start), http.StatusConflict, ErrorCodeInvalidRunStatus)
		k.put(t, original, domain.RunStateCompleted)

		runOf(t, send(writer, original, "early", start), http.StatusCreated)
	})

	// The stored answer holds the run, so it is for a caller that may still replay it.
	t.Run("a caller that lost the permission", func(t *testing.T) {
		original := k.ended(t, domain.RunKindJob, domain.RunStateCompleted)
		loser := k.keyWith(t, "", domain.PermissionRunsWrite, domain.PermissionProjectsManage)
		runOf(t, send(loser, original, "lost", start), http.StatusCreated)
		for _, left := range []string{domain.PermissionRunsRead, domain.PermissionDeadLettersReplay} {
			tag, err := k.db.Pool.Exec(t.Context(),
				`UPDATE api_keys SET scopes = ARRAY[$2] WHERE project_id = $1 AND name = $3`,
				k.project, left, "key-"+domain.PermissionRunsWrite+"-"+domain.PermissionProjectsManage)
			require.NoError(t, err)
			require.EqualValues(t, 1, tag.RowsAffected())

			refused := send(loser, original, "lost", start)

			assertRefused(t, refused, http.StatusForbidden, ErrorCodeForbidden)
			assert.Empty(t, refused.Header().Get("Idempotency-Replayed"))
		}
		assert.Equal(t, 1, k.replaysOf(t, original))
	})
}
