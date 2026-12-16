package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// EndpointDispatchRead is the state one dispatch guard read answers with. It is
// the endpoint circuit decision, the endpoint health score and, when asked for,
// the job health window the adaptive timeout uses.
type EndpointDispatchRead struct {
	CircuitAllowed bool
	CircuitRetryAt *time.Time
	HealthScore    *domain.EndpointHealthScore
	JobHealth      *JobHealthStats
}

// DispatchHeaderRead is what one dispatch header read answers with. CheckpointLoaded
// distinguishes a missing checkpoint from one that could not be read.
type DispatchHeaderRead struct {
	Secrets          []domain.JobSecret
	Checkpoint       *domain.RunCheckpoint
	CheckpointLoaded bool
}

const (
	readEndpointCircuitSQL = `
		SELECT endpoint_url, state, consecutive_failures, opened_at, half_open_until, updated_at, created_at
		FROM endpoint_circuit_state
		WHERE endpoint_url = $1`
	readEndpointHealthSQL = `
		SELECT endpoint_url, health_score, success_rate, timeout_rate, COALESCE(error_rate, 0.0), latency_score,
		       total_requests, last_latency_ms, updated_at, created_at
		FROM endpoint_health_scores
		WHERE endpoint_url = $1`
)

// ReadEndpointDispatch reads the endpoint circuit state, the endpoint health
// score and, when jobID is set, the job's health stats in one round trip. The
// circuit's open-transition slow path still runs under its row lock after the
// read. Any error returns nothing; callers then use their single-read paths so
// each failure keeps its own handling.
//
//nolint:maintidx // one query path with per-row scanning
func (q *Queries) ReadEndpointDispatch(
	ctx context.Context,
	endpointKey string,
	now time.Time,
	projectID, jobID string,
	since time.Time,
) (EndpointDispatchRead, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadEndpointDispatch")
	defer span.End()

	batch := &pgx.Batch{}
	batch.Queue(readEndpointCircuitSQL, endpointKey)
	batch.Queue(readEndpointHealthSQL, endpointKey)
	readJobStats := jobID != ""
	var statsQuery string
	var statsArgs []any
	if readJobStats {
		statsQuery, statsArgs = jobHealthStatsQuery(jobID, since, projectID)
		batch.Queue(statsQuery, statsArgs...)
	}

	var (
		out       EndpointDispatchRead
		circuit   *domain.EndpointCircuitState
		health    *domain.EndpointHealthScore
		jobHealth *JobHealthStats
	)
	err := q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		var readErr error
		circuit, readErr = readEndpointCircuitFromBatch(results)
		if readErr != nil {
			return readErr
		}
		health, readErr = readEndpointHealthFromBatch(results)
		if readErr != nil {
			return readErr
		}
		if readJobStats {
			jobHealth, readErr = readJobHealthFromBatch(results)
			if readErr != nil {
				return readErr
			}
		}
		return nil
	})
	if err != nil {
		return EndpointDispatchRead{}, fmt.Errorf("read endpoint dispatch: %w", err)
	}

	switch {
	case circuit == nil || circuit.State == domain.CircuitStateClosed:
		out.CircuitAllowed = true
	case endpointCircuitCoolingDown(circuit, now):
		out.CircuitRetryAt = circuit.HalfOpenUntil
	default:
		allowed, retryAt, err := q.canDispatchEndpointLocked(ctx, endpointKey, now)
		if err != nil {
			return EndpointDispatchRead{}, err
		}
		out.CircuitAllowed = allowed
		out.CircuitRetryAt = retryAt
	}
	out.HealthScore = health
	out.JobHealth = jobHealth
	return out, nil
}

func readEndpointCircuitFromBatch(results pgx.BatchResults) (*domain.EndpointCircuitState, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, nil //nolint:nilnil // no circuit row is a closed circuit
	}
	state, err := scanEndpointCircuitState(rows)
	if err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return state, nil
}

func readEndpointHealthFromBatch(results pgx.BatchResults) (*domain.EndpointHealthScore, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, nil //nolint:nilnil // no health row is the healthy default
	}
	health, err := scanEndpointHealthScore(rows)
	if err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return health, nil
}

func readJobHealthFromBatch(results pgx.BatchResults) (*JobHealthStats, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, err
	}
	stats, err := scanJobHealth(rows, 1)
	if err != nil {
		return nil, err
	}
	return stats[0], nil
}

// ReadDispatchHeaderInputs reads a job's secrets and, when runID is set, the
// latest checkpoint of that run in one round trip. The project deleted check is
// part of the same batch, so a dispatch opens its headers with one database
// round trip before any value is decrypted.
//
//nolint:gocognit,maintidx,gocyclo,cyclop // one query path with per-row scanning
func (q *Queries) ReadDispatchHeaderInputs(
	ctx context.Context,
	secretScope ProjectScope,
	jobID, environment string,
	runScope ProjectScope,
	runID string,
) (DispatchHeaderRead, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadDispatchHeaderInputs")
	defer span.End()

	projectID, _, err := bindScope(secretScope)
	if err != nil {
		return DispatchHeaderRead{}, fmt.Errorf("list secrets by job: %w", err)
	}
	readCheckpoint := runID != ""
	var runProjectID string
	if readCheckpoint {
		runProjectID, _, err = bindScope(runScope)
		if err != nil {
			return DispatchHeaderRead{}, fmt.Errorf("get latest checkpoint: %w", err)
		}
	}

	batch := &pgx.Batch{}
	batch.Queue(requireWritableProjectSQL, projectID)
	batch.Queue(listJobSecretsByJobSQL, jobID, projectID, environment, defaultSecretEnvironmentSlug)
	var checkpointQuery string
	var checkpointArgs []any
	if readCheckpoint {
		checkpointQuery, checkpointArgs = latestCheckpointQuery(runID, runProjectID)
		batch.Queue(checkpointQuery, checkpointArgs...)
	}

	var (
		secrets      []domain.JobSecret
		environments []string
		envelopes    []domain.SealedValue
		checkpoint   *domain.RunCheckpoint
	)
	err = q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		deleted, checkErr := readProjectDeletedFromBatch(results)
		if checkErr != nil {
			return fmt.Errorf("check project is writable: %w", checkErr)
		}
		if deleted {
			return fmt.Errorf("list secrets by job: %w", ErrProjectDeleted)
		}
		rows, queryErr := results.Query()
		if queryErr != nil {
			return fmt.Errorf("list secrets by job: %w", queryErr)
		}
		secrets, environments, envelopes, checkErr = scanJobSecretsByJob(rows, projectID, jobID)
		if checkErr != nil {
			return checkErr
		}
		if readCheckpoint {
			checkpoint, checkErr = readLatestCheckpointFromBatch(results)
			if checkErr != nil {
				return fmt.Errorf("get latest checkpoint: %w", checkErr)
			}
		}
		return nil
	})
	if err != nil {
		return DispatchHeaderRead{}, err
	}

	values, failed, err := q.openEnvironmentValues(ctx, projectID, environments, envelopes)
	if err != nil {
		if failed >= 0 {
			return DispatchHeaderRead{}, fmt.Errorf("list secrets by job: secret %s: %w", secrets[failed].SecretKey, err) //nolint:nilaway // failed holds indexes into secrets
		}
		return DispatchHeaderRead{}, fmt.Errorf("list secrets by job: %w", err)
	}
	for i := range secrets {
		secrets[i].Value = domain.NewSecretValue(values[i].Reveal())
		values[i].Destroy()
	}
	return DispatchHeaderRead{
		Secrets:          secrets,
		Checkpoint:       checkpoint,
		CheckpointLoaded: readCheckpoint,
	}, nil
}

func readProjectDeletedFromBatch(results pgx.BatchResults) (bool, error) {
	rows, err := results.Query()
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var deleted bool
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return false, err
		}
		return false, nil
	}
	if err := rows.Scan(&deleted); err != nil {
		return false, err
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return deleted, nil
}

func readLatestCheckpointFromBatch(results pgx.BatchResults) (*domain.RunCheckpoint, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, nil //nolint:nilnil // no checkpoint is not an error
	}
	cp, err := scanRunCheckpoint(rows)
	if err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return cp, nil
}
