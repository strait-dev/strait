package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// A trigger key makes a repeated trigger answer with the run the first one made.
// The row is claimed in the transaction that inserts the run, so a rolled back
// trigger leaves no key behind. A key answers while its 24 hour window is open,
// and past it for as long as its run holds it: until a job run finishes, an
// expired one included until retention deletes it.

// TriggerKeyKind is what a trigger key is scoped to.
type TriggerKeyKind string

const (
	TriggerKeyJob      TriggerKeyKind = "job"
	TriggerKeyPipeline TriggerKeyKind = "pipeline"
)

// TriggerKeyTTL is the window in which a repeated key answers with the first
// run.
const TriggerKeyTTL = 24 * time.Hour

// The states in which a run keeps its key past the window. An expired run never
// did its work, so a repeat of its trigger must find it instead of starting
// another. A pipeline run also keeps it until its undo has ended.
const (
	triggerKeyHeldRunStates = `('scheduled', 'queued', 'running', 'waiting', 'paused', 'expired')`
	// state-ok: read for the one run a key points at, found by its id.
	triggerKeyHeldRun      = `r.state IN ` + triggerKeyHeldRunStates
	triggerKeyHeldPipeline = `(r.status IN ('running', 'paused') OR r.undo_state = 'running')`
)

// TriggerKey is one idempotency key of a job or a pipeline.
type TriggerKey struct {
	ProjectID    string
	Kind         TriggerKeyKind
	DefinitionID string
	Key          string
}

// The project row is locked before the key row, in the order every run insert
// takes them, so a project delete cannot deadlock with a trigger.
func triggerKeyClaimSQL(definitions, environment string) string {
	return `
		WITH run_project AS MATERIALIZED (
			SELECT deleted_at FROM projects WHERE id = $1::uuid FOR KEY SHARE
		)
		INSERT INTO trigger_keys AS k (project_id, environment_id, scope_kind, scope_id, key, run_id, expires_at)
		SELECT d.project_id, ` + environment + `, $2::text, d.id, $4::text, $5::uuid,
		       NOW() + $6::bigint * INTERVAL '1 microsecond'
		FROM ` + definitions + ` d
		WHERE d.id = $3::uuid AND d.project_id = $1::uuid AND ` + runProjectLive + `
		ON CONFLICT (project_id, scope_kind, scope_id, key, environment_id)
		DO UPDATE SET run_id = k.run_id
		RETURNING k.id, k.run_id`
}

// triggerKeyTakeOverSQL hands a locked key to a new run when the run it points
// at no longer answers for it.
func triggerKeyTakeOverSQL(runs, held string) string {
	return `
		UPDATE trigger_keys k
		SET run_id = $2::uuid, created_at = NOW(), expires_at = NOW() + $3::bigint * INTERVAL '1 microsecond'
		WHERE k.id = $1::uuid
		  AND ` + triggerKeyFree(runs, held)
}

// triggerKeyFree is the condition that the run key k points at no longer answers for it: gone,
// or no longer holding it with the window closed.
func triggerKeyFree(runs, held string) string {
	return `NOT EXISTS (
			SELECT 1 FROM ` + runs + ` r
			WHERE r.id = k.run_id AND r.project_id = k.project_id
			  AND (k.expires_at > NOW() OR ` + held + `))`
}

// ClaimTriggerKey gives key to runID inside db's transaction. When the key
// already answers with another run, it changes nothing and returns that run's
// id. A concurrent claim of the same key waits for this transaction to end.
//
// db must be a transaction that also inserts the run.
func ClaimTriggerKey(ctx context.Context, db DBTX, key TriggerKey, runID string) (heldBy string, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimTriggerKey")
	defer span.End()

	claim := triggerKeyClaimSQL("jobs", "d.environment_id")
	takeOver := triggerKeyTakeOverSQL("runs", triggerKeyHeldRun)
	notFound := ErrJobNotFound
	if key.Kind == TriggerKeyPipeline {
		claim = triggerKeyClaimSQL("pipelines", "NULL::uuid")
		takeOver = triggerKeyTakeOverSQL("pipeline_runs", triggerKeyHeldPipeline)
		notFound = ErrPipelineNotFound
	}

	var rowID, holder string
	err = db.QueryRow(ctx, claim,
		key.ProjectID, string(key.Kind), key.DefinitionID, key.Key, runID, TriggerKeyTTL.Microseconds(),
	).Scan(&rowID, &holder)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("claim trigger key: %w", notFound)
	}
	if err != nil {
		return "", fmt.Errorf("claim trigger key: %w", err)
	}
	if strings.EqualFold(holder, runID) {
		return "", nil
	}

	// A new statement, so it sees the holder run as committed while the claim
	// above waited for the row.
	tag, err := db.Exec(ctx, takeOver, rowID, runID, TriggerKeyTTL.Microseconds())
	if err != nil {
		return "", fmt.Errorf("claim trigger key: take over: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return "", nil
	}
	return holder, nil
}

// SetTriggerKeyRun points a key claimed in this transaction at the run that was
// created for it, when the run's id was not known at the time of the claim.
func SetTriggerKeyRun(ctx context.Context, db DBTX, key TriggerKey, claimedFor, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetTriggerKeyRun")
	defer span.End()

	tag, err := db.Exec(ctx, `
		UPDATE trigger_keys SET run_id = $6::uuid
		WHERE project_id = $1::uuid AND scope_kind = $2::text AND scope_id = $3::uuid
		  AND key = $4::text AND run_id = $5::uuid`,
		key.ProjectID, string(key.Kind), key.DefinitionID, key.Key, claimedFor, runID)
	if err != nil {
		return fmt.Errorf("set trigger key run: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("set trigger key run: key is not claimed by %s", claimedFor)
	}
	return nil
}

// GetRunByIdempotencyKey returns the run the job's key answers with, in the
// job's own project and environment. It returns nil when the key is free.
func (q *Queries) GetRunByIdempotencyKey(ctx context.Context, jobID, idempotencyKey string) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunByIdempotencyKey")
	defer span.End()

	// run-kinds: job. The statement names the job.
	query := `SELECT ` + runSelectColumns() + `
		FROM jobs d
		JOIN trigger_keys k ON k.project_id = d.project_id AND k.scope_kind = 'job' AND k.scope_id = d.id
		  AND k.key = $2::text AND k.environment_id IS NOT DISTINCT FROM d.environment_id
		JOIN runs r ON r.id = k.run_id AND r.project_id = k.project_id
		WHERE d.id = $1::uuid
		  AND (k.expires_at > NOW() OR r.state IN ` + triggerKeyHeldRunStates + `)`

	run, err := dbscan.ScanRun(q.db.QueryRow(ctx, query, jobID, idempotencyKey))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get run by idempotency key: %w", err)
	}
	return run, nil
}

// TriggerKeyRunID returns the id of the run a key of the scope's project points
// at, "" when the project has no such key.
func (q *Queries) TriggerKeyRunID(ctx context.Context, scope ProjectScope, kind TriggerKeyKind, definitionID, key string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TriggerKeyRunID")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return "", fmt.Errorf("get trigger key: %w", err)
	}
	var runID string
	err = q.db.QueryRow(ctx, `
		SELECT run_id FROM trigger_keys
		WHERE project_id = $1::uuid AND scope_kind = $2::text AND scope_id = $3::uuid AND key = $4::text
		  AND `+liveProject("$1"),
		projectID, string(kind), definitionID, key).Scan(&runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get trigger key: %w", err)
	}
	return runID, nil
}

// DeleteExpiredIdempotencyEntries deletes up to limit trigger keys whose window
// has closed and whose run no longer holds them.
func (q *Queries) DeleteExpiredIdempotencyEntries(ctx context.Context, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteExpiredIdempotencyEntries")
	defer span.End()

	if limit <= 0 {
		limit = 10000
	}
	// expires_at is checked again by the delete itself, which re-reads a row that
	// a trigger took over while the delete waited for it.
	//
	// run-kinds: all. A run of any kind holds its key while it is open, so the states are those of
	// state and not of index_state.
	tag, err := q.db.Exec(ctx, `
		DELETE FROM trigger_keys
		WHERE id IN (
			SELECT k.id FROM trigger_keys k
			WHERE k.expires_at <= NOW()
			  AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = k.run_id AND r.state IN `+triggerKeyHeldRunStates+`)
			  AND NOT EXISTS (SELECT 1 FROM pipeline_runs r WHERE r.id = k.run_id AND `+triggerKeyHeldPipeline+`)
			ORDER BY k.expires_at
			LIMIT $1
		)
		AND expires_at <= NOW()`, limit)
	if err != nil {
		return 0, fmt.Errorf("delete expired idempotency entries: %w", err)
	}
	return tag.RowsAffected(), nil
}
