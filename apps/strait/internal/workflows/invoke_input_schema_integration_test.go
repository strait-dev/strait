//go:build integration

package workflows_test

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/workflows"
)

// A child workflow gets an input its input schema accepts, as a run triggered over the API does: the opening of the
// invoke pins the child to a version, so the input is held to that version's schema in the save, and a save with an
// input the schema refuses is refused bad_request at the input, with nothing saved.
func TestInvokeInputIsHeldToTheChildSchema_WFL256(t *testing.T) {
	s := newSelectDB(t, "workflows-invoke-input-schema")
	saver := workflows.NewSaver(s.q)
	workflow := func(slug, schema string) {
		t.Helper()
		id := uuid.NewString()
		_, err := s.pool.Exec(t.Context(), `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)`, id, s.project, slug)
		require.NoError(t, err)
		var version string
		hash := sha256.Sum256([]byte(slug))
		require.NoError(t, s.pool.QueryRow(t.Context(), `
			INSERT INTO workflow_versions (project_id, workflow_id, code_version, definition_hash, name, max_attempts,
				dispatch_mode, queue_name, protocol_version, input_schema)
			VALUES ($1, $2, 'v1', $3, $4, 3, 'worker', 'default', '1.0', $5::json) RETURNING id::text`,
			s.project, id, hash[:], slug, schema).Scan(&version))
		_, err = s.pool.Exec(t.Context(), `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, id, version)
		require.NoError(t, err)
	}
	workflow("strict-child", `{"type":"object","required":["order_id"],"properties":{"order_id":{"type":"string"}}}`)
	workflow("open-child", `null`)

	invoke := func(t *testing.T, run, name, wait string) (*workflows.SaveReply, error) {
		t.Helper()
		return saver.Save(t.Context(), workflows.Caller{RunID: run, ProjectID: s.project, Attempt: 1, Claim: 1},
			&workflows.SaveRequest{Steps: []workflows.StepWrite{{
				Name: name, Type: string(domain.StepTypeInvoke), State: workflows.StepWaiting, Wait: json.RawMessage(wait),
			}}})
	}
	rows := func(t *testing.T, run string) (steps, waits int) {
		t.Helper()
		require.NoError(t, s.pool.QueryRow(t.Context(), `
			SELECT (SELECT count(*) FROM workflow_run_steps WHERE run_id = $1),
				(SELECT count(*) FROM workflow_run_waits WHERE run_id = $1)`, run).Scan(&steps, &waits))
		return steps, waits
	}

	t.Run("WFL-256 an inline input the child's schema refuses is refused with the save", func(t *testing.T) {
		run := s.run(t)
		for name, input := range map[string]string{
			"wrong type": `,"input":{"order_id":7}`, "missing field": `,"input":{}`, "no input": ``,
		} {
			_, err := invoke(t, run, "child", `{"invoke":{"kind":"workflow","slug":"strict-child"}`+input+`}`)
			refusal, ok := errors.AsType[*workflows.ProtocolError](err)
			require.True(t, ok, "%s: %v", name, err)
			assert.Equal(t, workflows.CodeBadRequest, refusal.Code, name)
			assert.Equal(t, "wait.input", refusal.Field, name)
			steps, waits := rows(t, run)
			assert.Zero(t, steps, "%s: nothing is saved", name)
			assert.Zero(t, waits, "%s: no child waits to start", name)
		}
	})

	t.Run("WFL-256 an input the child's schema accepts opens the invoke", func(t *testing.T) {
		run := s.run(t)
		reply, err := invoke(t, run, "child", `{"invoke":{"kind":"workflow","slug":"strict-child"},"input":{"order_id":"o-7"}}`)
		require.NoError(t, err)
		require.Len(t, reply.Saved, 1)
		assert.Equal(t, workflows.StepWaiting, reply.Saved[0].State)
		steps, waits := rows(t, run)
		assert.Equal(t, 1, steps)
		assert.Equal(t, 1, waits)
	})

	t.Run("WFL-256 a child without an input schema takes any input", func(t *testing.T) {
		run := s.run(t)
		_, err := invoke(t, run, "child", `{"invoke":{"kind":"workflow","slug":"open-child"},"input":[1,2,3]}`)
		require.NoError(t, err)
	})

	t.Run("WFL-256 a target that does not exist is still the saved failure the code can catch", func(t *testing.T) {
		run := s.run(t)
		reply, err := invoke(t, run, "child", `{"invoke":{"kind":"workflow","slug":"no-such-child"},"input":{"order_id":7}}`)
		require.NoError(t, err)
		require.Len(t, reply.Saved, 1)
		assert.Equal(t, workflows.StepFailed, reply.Saved[0].State)
	})
}
