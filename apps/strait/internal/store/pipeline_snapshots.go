package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// GetOrCreatePipelineSnapshot returns an existing snapshot for the given
// (pipelineID, versionID) pair, or creates a new one by serializing the
// current pipeline metadata and steps.
//
//nolint:maintidx // Build, dedupe and upsert one snapshot.
func (q *Queries) GetOrCreatePipelineSnapshot(
	ctx context.Context,
	wf *domain.Pipeline,
	steps []domain.PipelineStep,
) (*domain.PipelineSnapshot, error) {
	q = q.forRecord(ctx, wf.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetOrCreatePipelineSnapshot")
	defer span.End()

	def := domain.PipelineSnapshotDefinition{
		Pipeline: domain.PipelineSnapshotMeta{
			ID:                wf.ID,
			ProjectID:         wf.ProjectID,
			Name:              wf.Name,
			Slug:              wf.Slug,
			Description:       wf.Description,
			Tags:              wf.Tags,
			Version:           wf.Version,
			VersionID:         wf.VersionID,
			TimeoutSecs:       wf.TimeoutSecs,
			MaxConcurrentRuns: wf.MaxConcurrentRuns,
			MaxParallelSteps:  wf.MaxParallelSteps,
		},
		Steps: steps,
	}

	defJSON, err := json.Marshal(def)
	if err != nil {
		return nil, fmt.Errorf("marshal snapshot definition: %w", err)
	}
	hash := pipelineSnapshotDefinitionHash(defJSON)

	// Dedupe exact definition matches by (project_id, pipeline_id, version_id,
	// definition_hash). Trigger-time step overrides change the serialized step set
	// (and thus the hash) while keeping the version stable, so version_id alone is
	// insufficient. This runs for versionless snapshots too (version_id == ""):
	// the ON CONFLICT below uses a partial unique index that only covers
	// version_id != '', so without this lookup every re-trigger of a versionless
	// pipeline would insert a duplicate row, growing the table unbounded.
	if existing, err := q.getPipelineSnapshotByVersionAndHash(ctx, wf.ProjectID, wf.ID, wf.VersionID, hash); err == nil && existing != nil {
		return existing, nil
	}

	snapshot := &domain.PipelineSnapshot{
		ID:         uuid.Must(uuid.NewV7()).String(),
		PipelineID: wf.ID,
		VersionID:  wf.VersionID,
		Version:    wf.Version,
		Definition: defJSON,
	}

	query := `
		INSERT INTO pipeline_snapshots (id, pipeline_id, project_id, version_id, version, definition, definition_hash, environment_id)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, (SELECT w.environment_id FROM pipelines w WHERE w.id = $2))
		ON CONFLICT (pipeline_id, version_id, definition_hash) WHERE version_id != ''
		DO UPDATE SET id = pipeline_snapshots.id
		RETURNING id, created_at`

	err = q.db.QueryRow(
		ctx, query,
		snapshot.ID,
		snapshot.PipelineID,
		wf.ProjectID,
		snapshot.VersionID,
		snapshot.Version,
		snapshot.Definition,
		hash,
	).Scan(&snapshot.ID, &snapshot.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("insert pipeline snapshot: %w", err)
	}

	return snapshot, nil
}

func pipelineSnapshotDefinitionHash(definition []byte) string {
	sum := sha256.Sum256(definition)
	return hex.EncodeToString(sum[:])
}

// GetPipelineSnapshotScoped is GetPipelineSnapshot for a snapshot of the project.
func (q *Queries) GetPipelineSnapshotScoped(ctx context.Context, scope ProjectScope, id string) (*domain.PipelineSnapshot, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineSnapshotScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline snapshot: %w", err)
	}
	return q.GetPipelineSnapshot(ctx, projectID, id)
}

// GetPipelineSnapshot retrieves a pipeline snapshot by ID, scoped to the
// caller's project so a snapshot id from one tenant cannot read another
// tenant's snapshot definition.
func (q *Queries) GetPipelineSnapshot(ctx context.Context, projectID, id string) (*domain.PipelineSnapshot, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineSnapshot")
	defer span.End()

	query := `
		SELECT id, pipeline_id, version_id, version, definition, created_at
		FROM pipeline_snapshots
		WHERE id = $1 AND project_id = $2`

	var s domain.PipelineSnapshot
	var defBytes []byte
	err := q.db.QueryRow(ctx, query, id, projectID).Scan(
		&s.ID, &s.PipelineID, &s.VersionID, &s.Version, &defBytes, &s.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineSnapshotNotFound
		}
		return nil, fmt.Errorf("get pipeline snapshot: %w", err)
	}
	s.Definition = json.RawMessage(defBytes)
	return &s, nil
}

// getPipelineSnapshotByVersionAndHash retrieves a snapshot by exact definition
// identity within a pipeline version.
func (q *Queries) getPipelineSnapshotByVersionAndHash(ctx context.Context, projectID, pipelineID, versionID, definitionHash string) (*domain.PipelineSnapshot, error) {
	query := `
		SELECT id, pipeline_id, version_id, version, definition, created_at
		FROM pipeline_snapshots
		WHERE pipeline_id = $1 AND version_id = $2 AND definition_hash = $3 AND project_id = $4`

	var s domain.PipelineSnapshot
	var defBytes []byte
	err := q.db.QueryRow(ctx, query, pipelineID, versionID, definitionHash, projectID).Scan(
		&s.ID, &s.PipelineID, &s.VersionID, &s.Version, &defBytes, &s.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get pipeline snapshot by version: %w", err)
	}
	s.Definition = json.RawMessage(defBytes)
	return &s, nil
}

// ParseSnapshotDefinition deserializes a snapshot's JSONB definition into steps
// and validates that the result is well-formed.
func ParseSnapshotDefinition(definition json.RawMessage) (*domain.PipelineSnapshotDefinition, error) {
	if len(definition) == 0 {
		return nil, errors.New("snapshot definition is empty")
	}
	var def domain.PipelineSnapshotDefinition
	if err := json.Unmarshal(definition, &def); err != nil {
		return nil, fmt.Errorf("unmarshal snapshot definition: %w", err)
	}
	// Validate: check for duplicate step refs which would silently overwrite
	// in any stepByRef map built from these steps.
	seen := make(map[string]struct{}, len(def.Steps))
	for i := range def.Steps {
		ref := def.Steps[i].StepRef
		if _, dup := seen[ref]; dup && ref != "" {
			return nil, fmt.Errorf("duplicate step_ref %q in snapshot", ref)
		}
		seen[ref] = struct{}{}
	}
	return &def, nil
}

// ListPipelineSnapshotsByPipeline returns snapshots for a pipeline, newest
// first, scoped to the caller's project.
func (q *Queries) ListPipelineSnapshotsByPipeline(ctx context.Context, projectID, pipelineID string, limit int) ([]domain.PipelineSnapshot, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineSnapshotsByPipeline")
	defer span.End()

	query := `
		SELECT id, pipeline_id, version_id, version, definition, created_at
		FROM pipeline_snapshots
		WHERE pipeline_id = $1 AND project_id = $2
		ORDER BY created_at DESC
		LIMIT $3`

	rows, err := q.db.Query(ctx, query, pipelineID, projectID, limit)
	if err != nil {
		return nil, fmt.Errorf("list pipeline snapshots: %w", err)
	}
	defer rows.Close()

	snapshots := make([]domain.PipelineSnapshot, 0, limit)
	for rows.Next() {
		var s domain.PipelineSnapshot
		var defBytes []byte
		if err := rows.Scan(&s.ID, &s.PipelineID, &s.VersionID, &s.Version, &defBytes, &s.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan pipeline snapshot: %w", err)
		}
		s.Definition = json.RawMessage(defBytes)
		snapshots = append(snapshots, s)
	}

	return snapshots, rows.Err()
}

// PipelineSnapshotStore defines snapshot operations for the Store interface.
type PipelineSnapshotStore interface {
	GetOrCreatePipelineSnapshot(ctx context.Context, wf *domain.Pipeline, steps []domain.PipelineStep) (*domain.PipelineSnapshot, error)
	GetPipelineSnapshot(ctx context.Context, projectID, id string) (*domain.PipelineSnapshot, error)
	ListPipelineSnapshotsByPipeline(ctx context.Context, projectID, pipelineID string, limit int) ([]domain.PipelineSnapshot, error)
}

// Ensure Queries implements PipelineSnapshotStore.
var _ PipelineSnapshotStore = (*Queries)(nil)
