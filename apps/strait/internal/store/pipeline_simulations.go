package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrPipelineSimulationNotFound is returned for a simulation that does not exist, is
// past its retention, or is not shared under the token given.
var ErrPipelineSimulationNotFound = errors.New("pipeline simulation not found")

// simulationKept is the clause of a simulation that is not past its retention, which
// the sweep may not have deleted yet. param is the placeholder of the retention.
func simulationKept(param string) string {
	return "created_at > now() - " + param + "::interval"
}

// CreatePipelineSimulation saves the simulation of a pipeline of the project, and fills
// in its id and times. It returns ErrPipelineNotFound when the project has no such
// pipeline.
func (q *Queries) CreatePipelineSimulation(ctx context.Context, scope ProjectScope, sim *domain.PipelineSimulation) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineSimulation")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create pipeline simulation: %w", err)
	}
	var injected []byte
	if len(sim.FailureInjection) > 0 {
		if injected, err = json.Marshal(sim.FailureInjection); err != nil {
			return fmt.Errorf("create pipeline simulation: marshal failures: %w", err)
		}
	}
	if sim.ID == "" {
		sim.ID = uuid.Must(uuid.NewV7()).String()
	}
	err = q.db.QueryRow(ctx, `
		INSERT INTO pipeline_simulations (
			id, pipeline_id, pipeline_version, project_id, environment_id, user_id, mode, failure_inject, result)
		SELECT $1, p.id, $4, p.project_id, p.environment_id, $5, $6, $7, $8
		FROM pipelines p
		WHERE p.id = $2 AND p.project_id = $3
		RETURNING created_at`,
		sim.ID, sim.PipelineID, projectID, sim.PipelineVersion, sim.CreatedBy, sim.Mode, injected, []byte(sim.Result),
	).Scan(&sim.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrPipelineNotFound
	}
	if err != nil {
		return fmt.Errorf("create pipeline simulation: %w", err)
	}
	sim.ProjectID = projectID
	sim.ExpiresAt = sim.CreatedAt.Add(domain.PipelineSimulationRetention)
	return nil
}

const pipelineSimulationSelect = `
	SELECT id, pipeline_id, COALESCE(pipeline_version, 0), project_id, user_id, mode, failure_inject, result, created_at,
	       CASE WHEN share_expires_at > now() THEN share_expires_at END
	FROM pipeline_simulations`

func scanPipelineSimulation(row pgx.Row) (*domain.PipelineSimulation, error) {
	var (
		sim              domain.PipelineSimulation
		injected, result []byte
	)
	err := row.Scan(&sim.ID, &sim.PipelineID, &sim.PipelineVersion, &sim.ProjectID, &sim.CreatedBy, &sim.Mode,
		&injected, &result, &sim.CreatedAt, &sim.ShareExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPipelineSimulationNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("scan pipeline simulation: %w", err)
	}
	if len(injected) > 0 {
		if err := json.Unmarshal(injected, &sim.FailureInjection); err != nil {
			return nil, fmt.Errorf("read the failures of pipeline simulation %s: %w", sim.ID, err)
		}
	}
	sim.Result = result
	sim.ExpiresAt = sim.CreatedAt.Add(domain.PipelineSimulationRetention)
	return &sim, nil
}

// GetPipelineSimulationScoped returns a saved simulation of a pipeline of the project.
func (q *Queries) GetPipelineSimulationScoped(ctx context.Context, scope ProjectScope, pipelineID, id string) (*domain.PipelineSimulation, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineSimulationScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline simulation: %w", err)
	}
	return scanPipelineSimulation(q.db.QueryRow(ctx, pipelineSimulationSelect+`
		WHERE id = $1 AND pipeline_id = $2 AND project_id = $3 AND `+simulationKept("$4")+` AND `+liveProject("$3"),
		id, pipelineID, projectID, domain.PipelineSimulationRetention))
}

// GetSharedPipelineSimulation returns the simulation the project shares under the token
// with the hash, until the share ends.
func (q *Queries) GetSharedPipelineSimulation(ctx context.Context, scope ProjectScope, tokenHash string) (*domain.PipelineSimulation, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetSharedPipelineSimulation")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get shared pipeline simulation: %w", err)
	}
	return scanPipelineSimulation(q.db.QueryRow(ctx, pipelineSimulationSelect+`
		WHERE project_id = $1 AND share_token_hash = $2 AND share_expires_at > now()
		  AND `+simulationKept("$3")+` AND `+liveProject("$1"),
		projectID, tokenHash, domain.PipelineSimulationRetention))
}

// SharePipelineSimulation shares a saved simulation under the token with the hash, in
// place of the share it had, and returns when the share ends: after ttl, and never
// after the simulation itself.
func (q *Queries) SharePipelineSimulation(ctx context.Context, scope ProjectScope, pipelineID, id, tokenHash string, ttl time.Duration) (time.Time, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SharePipelineSimulation")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return time.Time{}, fmt.Errorf("share pipeline simulation: %w", err)
	}
	var expiresAt time.Time
	err = q.db.QueryRow(ctx, `
		UPDATE pipeline_simulations
		SET share_token_hash = $4, share_expires_at = LEAST(now() + $5::interval, created_at + $6::interval)
		WHERE id = $1 AND pipeline_id = $2 AND project_id = $3 AND `+simulationKept("$6")+`
		RETURNING share_expires_at`,
		id, pipelineID, projectID, tokenHash, ttl, domain.PipelineSimulationRetention).Scan(&expiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, ErrPipelineSimulationNotFound
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("share pipeline simulation: %w", err)
	}
	return expiresAt, nil
}

// RevokePipelineSimulationShare ends the share of a saved simulation, if it has one.
func (q *Queries) RevokePipelineSimulationShare(ctx context.Context, scope ProjectScope, pipelineID, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RevokePipelineSimulationShare")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("revoke pipeline simulation share: %w", err)
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE pipeline_simulations SET share_token_hash = NULL, share_expires_at = NULL
		WHERE id = $1 AND pipeline_id = $2 AND project_id = $3 AND `+simulationKept("$4"),
		id, pipelineID, projectID, domain.PipelineSimulationRetention)
	if err != nil {
		return fmt.Errorf("revoke pipeline simulation share: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrPipelineSimulationNotFound
	}
	return nil
}

// simulationSweepBatch is the most simulations one sweep deletes. The next sweep takes
// the rest.
const simulationSweepBatch = 10_000

// sweepPipelineSimulations deletes the simulations of every project past their retention.
func (q *Queries) sweepPipelineSimulations(ctx context.Context) (n int64, err error) {
	err = q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		tag, err := tq.db.Exec(ctx, `
			DELETE FROM pipeline_simulations
			WHERE id IN (SELECT id FROM pipeline_simulations WHERE created_at <= now() - $1::interval LIMIT $2)`,
			domain.PipelineSimulationRetention, simulationSweepBatch)
		if err != nil {
			return fmt.Errorf("sweep pipeline simulations: %w", err)
		}
		n = tag.RowsAffected()
		return nil
	})
	return n, err
}
