package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// JobKeyClaim asks for one idempotency key of a job on behalf of a run.
type JobKeyClaim struct {
	ProjectID string
	JobID     string
	Key       string
	RunID     string
}

// jobKeyID names a key the way trigger_keys does: ids compare without their case.
type jobKeyID struct{ projectID, jobID, key string }

func (c JobKeyClaim) id() jobKeyID {
	return jobKeyID{strings.ToLower(c.ProjectID), strings.ToLower(c.JobID), c.Key}
}

// claimJobKeysSQL is triggerKeyClaimSQL for many keys. Each statement takes its locks in one order,
// the projects by id and then the keys, so two requests that share keys cannot deadlock.
const claimJobKeysSQL = `
	WITH run_projects AS MATERIALIZED (
		SELECT id, deleted_at FROM projects WHERE id = ANY($1::uuid[])
		ORDER BY id
		FOR KEY SHARE
	)
	INSERT INTO trigger_keys AS k (project_id, environment_id, scope_kind, scope_id, key, run_id, expires_at)
	SELECT d.project_id, d.environment_id, '` + string(TriggerKeyJob) + `', d.id, c.key, c.run_id,
	       NOW() + $6::bigint * INTERVAL '1 microsecond'
	FROM unnest($2::uuid[], $3::uuid[], $4::text[], $5::uuid[]) AS c(project_id, job_id, key, run_id)
	JOIN jobs d ON d.id = c.job_id AND d.project_id = c.project_id
	WHERE NOT EXISTS (SELECT 1 FROM run_projects p WHERE p.id = d.project_id AND p.deleted_at IS NOT NULL)
	ORDER BY d.project_id, d.id, c.key
	ON CONFLICT (project_id, scope_kind, scope_id, key, environment_id)
	DO UPDATE SET run_id = k.run_id
	RETURNING k.id::text, k.project_id::text, k.scope_id::text, k.key, k.run_id::text`

// ClaimJobKeys is ClaimTriggerKey for many keys of jobs, in at most two statements. It returns,
// for each claim, the id of the run that holds its key, or "" when the key is the claim's run's
// now. Two claims of one key give it to the first: the second is held by the run that got it.
//
// db must be a transaction that also inserts the runs.
func ClaimJobKeys(ctx context.Context, db DBTX, claims []JobKeyClaim) (heldBy []string, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimJobKeys")
	defer span.End()

	heldBy = make([]string, len(claims))
	if len(claims) == 1 {
		c := claims[0]
		heldBy[0], err = ClaimTriggerKey(ctx, db, TriggerKey{
			ProjectID: c.ProjectID, Kind: TriggerKeyJob, DefinitionID: c.JobID, Key: c.Key,
		}, c.RunID)
		return heldBy, err
	}
	if len(claims) == 0 {
		return heldBy, nil
	}

	first := make(map[jobKeyID]int, len(claims))
	for i, c := range claims {
		if _, repeated := first[c.id()]; !repeated {
			first[c.id()] = i
		}
	}

	held, err := insertJobKeys(ctx, db, claims, first)
	if err != nil {
		return nil, err
	}
	if err := takeOverJobKeys(ctx, db, claims, held); err != nil {
		return nil, err
	}
	for _, key := range held {
		heldBy[key.claim] = key.holder
	}
	for i, c := range claims {
		if winner := first[c.id()]; winner != i {
			heldBy[i] = heldBy[winner]
			if heldBy[i] == "" {
				heldBy[i] = claims[winner].RunID
			}
		}
	}
	return heldBy, nil
}

// heldJobKey is a key that a claim found with another run. holder is cleared when the claim
// takes the key over.
type heldJobKey struct {
	claim         int
	rowID, holder string
}

// insertJobKeys claims every key once, for the claim first names, and returns the ones another
// run already holds.
func insertJobKeys(ctx context.Context, db DBTX, claims []JobKeyClaim, first map[jobKeyID]int) ([]*heldJobKey, error) {
	var projects []string
	projectIDs, jobIDs := make([]string, 0, len(first)), make([]string, 0, len(first))
	keys, runIDs := make([]string, 0, len(first)), make([]string, 0, len(first))
	for i, c := range claims {
		if first[c.id()] != i {
			continue
		}
		if !slices.Contains(projects, c.ProjectID) {
			projects = append(projects, c.ProjectID)
		}
		projectIDs, jobIDs = append(projectIDs, c.ProjectID), append(jobIDs, c.JobID)
		keys, runIDs = append(keys, c.Key), append(runIDs, c.RunID)
	}
	rows, err := db.Query(ctx, claimJobKeysSQL, projects, projectIDs, jobIDs, keys, runIDs, TriggerKeyTTL.Microseconds())
	if err != nil {
		return nil, fmt.Errorf("claim trigger keys: %w", err)
	}
	defer rows.Close()
	var held []*heldJobKey
	answered := 0
	for rows.Next() {
		var rowID, holder string
		var id jobKeyID
		if err := rows.Scan(&rowID, &id.projectID, &id.jobID, &id.key, &holder); err != nil {
			return nil, fmt.Errorf("claim trigger keys: %w", err)
		}
		claim, ok := first[id]
		if !ok {
			return nil, fmt.Errorf("claim trigger keys: unexpected key row %s", rowID)
		}
		answered++
		if !strings.EqualFold(holder, claims[claim].RunID) {
			held = append(held, &heldJobKey{claim: claim, rowID: rowID, holder: holder})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim trigger keys: %w", err)
	}
	if answered != len(first) {
		return nil, fmt.Errorf("claim trigger keys: %w", ErrJobNotFound)
	}
	return held, nil
}

// takeOverJobKeys gives each held key whose run no longer answers for it to its claim. It is a
// statement of its own, so it sees the holders as committed while the claims waited for their rows.
func takeOverJobKeys(ctx context.Context, db DBTX, claims []JobKeyClaim, held []*heldJobKey) error {
	if len(held) == 0 {
		return nil
	}
	byRow := make(map[string]*heldJobKey, len(held))
	rowIDs, runIDs := make([]string, len(held)), make([]string, len(held))
	for i, key := range held {
		rowIDs[i], runIDs[i] = key.rowID, claims[key.claim].RunID
		byRow[key.rowID] = key
	}
	// run-kinds: all. A key of a job names the job's run.
	rows, err := db.Query(ctx, `
		UPDATE trigger_keys k
		SET run_id = t.run_id, created_at = NOW(), expires_at = NOW() + $3::bigint * INTERVAL '1 microsecond'
		FROM unnest($1::uuid[], $2::uuid[]) AS t(id, run_id)
		WHERE k.id = t.id AND `+triggerKeyFree+`
		RETURNING k.id::text`, rowIDs, runIDs, TriggerKeyTTL.Microseconds())
	if err != nil {
		return fmt.Errorf("claim trigger keys: take over: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var rowID string
		if err := rows.Scan(&rowID); err != nil {
			return fmt.Errorf("claim trigger keys: take over: %w", err)
		}
		if key, ok := byRow[rowID]; ok {
			key.holder = ""
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("claim trigger keys: take over: %w", err)
	}
	return nil
}

// RunRef names a run and the state it was read in.
type RunRef struct {
	ID    string
	State domain.RunStateName
}

// ListRunsByIdempotencyKeys is GetRunByIdempotencyKey for many keys of a job. A key that is free is
// absent from the answer.
func (q *Queries) ListRunsByIdempotencyKeys(ctx context.Context, scope ProjectScope, jobID string, keys []string) (map[string]RunRef, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsByIdempotencyKeys")
	defer span.End()

	if len(keys) == 0 {
		return map[string]RunRef{}, nil
	}
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get runs by idempotency keys: %w", err)
	}
	// run-kinds: job. The statement names the job.
	rows, err := q.db.Query(ctx, `
		SELECT k.key, r.id::text, r.state
		FROM jobs d
		JOIN trigger_keys k ON k.project_id = d.project_id AND k.scope_kind = 'job' AND k.scope_id = d.id
		  AND k.key = ANY($2::text[]) AND k.environment_id IS NOT DISTINCT FROM d.environment_id
		JOIN runs r ON r.id = k.run_id AND r.project_id = k.project_id
		WHERE d.id = $1::uuid AND d.project_id = $3::uuid
		  AND (k.expires_at > NOW() OR r.state IN `+triggerKeyHeldRunStates+`)`, jobID, keys, projectID)
	if err != nil {
		return nil, fmt.Errorf("get runs by idempotency keys: %w", err)
	}
	defer rows.Close()
	holders := make(map[string]RunRef)
	for rows.Next() {
		var key string
		var run RunRef
		if err := rows.Scan(&key, &run.ID, &run.State); err != nil {
			return nil, fmt.Errorf("get runs by idempotency keys: %w", err)
		}
		holders[key] = run
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get runs by idempotency keys: %w", err)
	}
	return holders, nil
}

// PayloadMatch is what ListRecentRunsByPayloads knows about one payload.
type PayloadMatch struct {
	// First is the index of the first payload of the request equal to this one, its own when
	// none before it is.
	First int
	// Run is the newest run with the payload, or nil.
	Run *RunRef
}

// ListRecentRunsByPayloads is FindRecentRunByPayload for many payloads of a job, one answer per
// payload. The database compares the payloads, with each other too, so that 1 and 1.0 are equal.
func (q *Queries) ListRecentRunsByPayloads(
	ctx context.Context, scope ProjectScope, jobID string, payloads []json.RawMessage, window time.Duration,
) ([]PayloadMatch, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRecentRunsByPayloads")
	defer span.End()

	if len(payloads) == 0 {
		return nil, nil
	}
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("find recent runs by payloads: %w", err)
	}
	documents := make([][]byte, len(payloads))
	for i, payload := range payloads {
		documents[i] = payload
	}
	// run-kinds: job. The statement names the job.
	rows, err := q.db.Query(ctx, `
		WITH asked AS MATERIALIZED (
			SELECT payload, ord::int AS ord FROM unnest($2::jsonb[]) WITH ORDINALITY AS a(payload, ord)
		),
		recent AS (
			SELECT DISTINCT ON (r.payload) r.payload, r.id::text AS id, r.state
			FROM runs r
			WHERE r.definition_id = $1::uuid AND r.project_id = $4::uuid
			  AND r.created_at >= now() - $3::interval
			  AND r.payload IN (SELECT payload FROM asked)
			  AND r.environment_id IS NOT DISTINCT FROM (SELECT j.environment_id FROM jobs j WHERE j.id = $1::uuid)
			ORDER BY r.payload, r.created_at DESC
		)
		SELECT a.ord, min(a.ord) OVER (PARTITION BY a.payload), recent.id, recent.state
		FROM asked a
		LEFT JOIN recent ON recent.payload = a.payload`, jobID, documents, window, projectID)
	if err != nil {
		return nil, fmt.Errorf("find recent runs by payloads: %w", err)
	}
	defer rows.Close()
	matches := make([]PayloadMatch, len(payloads))
	for rows.Next() {
		var ord, first int
		var id, state *string
		if err := rows.Scan(&ord, &first, &id, &state); err != nil {
			return nil, fmt.Errorf("find recent runs by payloads: %w", err)
		}
		match := PayloadMatch{First: first - 1}
		if id != nil && state != nil {
			match.Run = &RunRef{ID: *id, State: domain.RunStateName(*state)}
		}
		matches[ord-1] = match
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("find recent runs by payloads: %w", err)
	}
	return matches, nil
}
