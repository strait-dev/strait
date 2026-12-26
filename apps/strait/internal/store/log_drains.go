package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

var ErrLogDrainNotFound = errors.New("log drain not found")

// logDrainSealedKey names the single entry of an auth_config document whose
// values are encrypted at rest. The column is JSONB, so the ciphertext is
// stored base64 encoded under this key. A document without it is a row written
// before encryption and is read as plaintext.
const logDrainSealedKey = "_sealed"

// sealLogDrainAuthConfig encrypts an auth_config JSON document with the secret
// encryption key. With no key configured, or an empty document, it returns the
// document unchanged.
func (q *Queries) sealLogDrainAuthConfig(plain []byte) ([]byte, error) {
	if q.secretEncryptionKey == "" || len(plain) == 0 || string(plain) == "{}" || string(plain) == "null" {
		return plain, nil
	}
	enc, err := q.secretEncryptor()
	if err != nil {
		return nil, fmt.Errorf("log drain auth config encryptor: %w", err)
	}
	ciphertext, err := enc.Encrypt(plain)
	if err != nil {
		return nil, fmt.Errorf("encrypt log drain auth config: %w", err)
	}
	sealed, err := json.Marshal(map[string]string{logDrainSealedKey: base64.StdEncoding.EncodeToString(ciphertext)})
	if err != nil {
		return nil, fmt.Errorf("marshal sealed log drain auth config: %w", err)
	}
	return sealed, nil
}

// openLogDrainAuthConfig decodes a stored auth_config document, decrypting it
// when it is sealed. A document that is not sealed is read as plaintext.
func (q *Queries) openLogDrainAuthConfig(stored []byte) (map[string]string, error) {
	if len(stored) == 0 {
		return nil, nil //nolint:nilnil // No stored config is a nil map.
	}
	var doc map[string]string
	if err := json.Unmarshal(stored, &doc); err != nil {
		return nil, fmt.Errorf("unmarshal log drain auth config: %w", err)
	}
	sealed, ok := doc[logDrainSealedKey]
	if !ok || len(doc) != 1 || q.secretEncryptionKey == "" {
		return doc, nil
	}
	ciphertext, err := base64.StdEncoding.DecodeString(sealed)
	if err != nil {
		return doc, nil //nolint:nilerr // not base64, so the single header is a plaintext header that shares the envelope key name
	}
	enc, err := q.secretEncryptor()
	if err != nil {
		return nil, fmt.Errorf("log drain auth config decryptor: %w", err)
	}
	plain, err := enc.Decrypt(ciphertext)
	if err != nil {
		// A lone header literally named like the envelope key, stored in
		// plaintext, is not ciphertext.
		return doc, nil //nolint:nilerr // see above: undecryptable means the value was never sealed
	}
	var opened map[string]string
	if err := json.Unmarshal(plain, &opened); err != nil {
		return nil, fmt.Errorf("unmarshal decrypted log drain auth config: %w", err)
	}
	return opened, nil
}

func (q *Queries) CreateLogDrain(ctx context.Context, drain *domain.LogDrain) error {
	q = q.forRecord(ctx, drain.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateLogDrain")
	defer span.End()

	authConfigJSON, err := json.Marshal(drain.AuthConfig)
	if err != nil {
		return fmt.Errorf("marshal log drain auth config: %w", err)
	}
	authConfigJSON, err = q.sealLogDrainAuthConfig(authConfigJSON)
	if err != nil {
		return err
	}

	levelFilter := drain.LevelFilter
	if levelFilter == nil {
		levelFilter = []string{}
	}

	_, err = q.db.Exec(ctx, `
		INSERT INTO log_drains (id, project_id, name, drain_type, endpoint_url, auth_type, auth_config, level_filter, enabled,
			environment_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NULLIF($10::text, '')::uuid)
	`, drain.ID, drain.ProjectID, drain.Name, drain.DrainType, drain.EndpointURL,
		drain.AuthType, authConfigJSON, levelFilter, drain.Enabled, callerEnvironment(ctx))
	if err != nil {
		return fmt.Errorf("create log drain: %w", err)
	}
	return nil
}

// CreateLogDrainWithOrgLimit serializes org-wide log-drain quota enforcement
// with row creation. This closes the handler-level check-then-insert race for
// launch plan caps.
func (q *Queries) CreateLogDrainWithOrgLimit(ctx context.Context, drain *domain.LogDrain, orgID string, maxDrains int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateLogDrainWithOrgLimit")
	defer span.End()

	if maxDrains < 0 || orgID == "" {
		return q.CreateLogDrain(ctx, drain)
	}

	if _, ok := TxFromContext(ctx); ok {
		return q.createLogDrainWithOrgLimitLocked(ctx, drain, orgID, maxDrains)
	}
	if _, ok := q.db.(pgx.Tx); ok {
		return q.createLogDrainWithOrgLimitLocked(ctx, drain, orgID, maxDrains)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return q.createLogDrainWithOrgLimitLocked(ctx, drain, orgID, maxDrains)
	}

	return q.withTx(ctx, func(txq *Queries) error {
		return txq.createLogDrainWithOrgLimitLocked(ctx, drain, orgID, maxDrains)
	})
}

func (q *Queries) createLogDrainWithOrgLimitLocked(ctx context.Context, drain *domain.LogDrain, orgID string, maxDrains int) error {
	if err := q.acquirePlanLimitLock(ctx, "log_drain_limit:"+orgID); err != nil {
		return err
	}

	count, err := q.CountLogDrainsByOrg(ctx, orgID)
	if err != nil {
		return fmt.Errorf("count log drains before create: %w", err)
	}
	if count >= maxDrains {
		return ErrLogDrainLimitExceeded
	}

	return q.CreateLogDrain(ctx, drain)
}

// GetLogDrainScoped reads a drain of the project. A drain of another project is not found.
func (q *Queries) GetLogDrainScoped(ctx context.Context, scope ProjectScope, drainID string) (*domain.LogDrain, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetLogDrainScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get log drain: %w", err)
	}

	d, err := q.readLogDrain(q.db.QueryRow(ctx, `
		SELECT `+logDrainColumns+` WHERE d.id = $1 AND d.project_id = $2 AND `+liveProject("$2"), drainID, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrLogDrainNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get log drain: %w", err)
	}
	return &d, nil
}

// logDrainColumns are what readLogDrain scans. A drain no run was fed to has no cursor row.
const logDrainColumns = `d.id, d.project_id, d.name, d.drain_type, d.endpoint_url, d.auth_type, d.auth_config, d.level_filter,
		d.enabled, d.created_at, d.updated_at,
		COALESCE(c.last_error, ''), c.last_error_at, c.failing_since, c.stopped_at
		FROM log_drains d
		LEFT JOIN log_drain_cursors c ON c.project_id = d.project_id AND c.drain_id = d.id`

func (q *Queries) readLogDrain(row pgx.Row) (domain.LogDrain, error) {
	var d domain.LogDrain
	var authConfig []byte
	if err := row.Scan(&d.ID, &d.ProjectID, &d.Name, &d.DrainType, &d.EndpointURL, &d.AuthType, &authConfig,
		&d.LevelFilter, &d.Enabled, &d.CreatedAt, &d.UpdatedAt,
		&d.LastError, &d.LastErrorAt, &d.FailingSince, &d.StoppedAt); err != nil {
		return d, fmt.Errorf("scan log drain: %w", err)
	}
	var err error
	if d.AuthConfig, err = q.openLogDrainAuthConfig(authConfig); err != nil {
		return d, err
	}
	d.Settle(d.Enabled)
	return d, nil
}

// ListLogDrainsScoped lists the drains of the project, newest first.
func (q *Queries) ListLogDrainsScoped(ctx context.Context, scope ProjectScope) ([]domain.LogDrain, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListLogDrainsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list log drains: %w", err)
	}

	rows, err := q.db.Query(ctx, `
		SELECT `+logDrainColumns+` WHERE d.project_id = $1 AND `+liveProject("$1")+` ORDER BY d.created_at DESC
	`, projectID)
	if err != nil {
		return nil, fmt.Errorf("list log drains: %w", err)
	}
	defer rows.Close()

	drains := make([]domain.LogDrain, 0)
	for rows.Next() {
		d, err := q.readLogDrain(rows)
		if err != nil {
			return nil, fmt.Errorf("list log drains: %w", err)
		}
		drains = append(drains, d)
	}
	return drains, rows.Err()
}

// UpdateLogDrain changes the columns of patch. A drain that this turns on starts anew: it keeps its place in
// the feed and its last error, and the times it failed, worked and stopped are cleared.
func (q *Queries) UpdateLogDrain(ctx context.Context, drainID, projectID string, patch map[string]any) error {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateLogDrain")
	defer span.End()

	//nolint:goconst // SEC-066 reads the allowlist keys as literals.
	allowedColumns := map[string]struct{}{
		"name":         {},
		"drain_type":   {},
		"endpoint_url": {},
		"auth_type":    {},
		"auth_config":  {},
		"level_filter": {},
		"enabled":      {},
		"updated_at":   {},
	}

	patch["updated_at"] = time.Now()

	setClauses := make([]string, 0, len(patch))
	args := make([]any, 0, 2+len(patch))
	args = append(args, drainID, projectID)
	param := 3
	for k, v := range patch {
		if _, ok := allowedColumns[k]; !ok {
			return &domain.FieldError{Field: k}
		}
		if k == "auth_config" {
			sealed, err := q.sealLogDrainAuthValue(v)
			if err != nil {
				return err
			}
			v = sealed
		}
		setClauses = append(setClauses, fmt.Sprintf("%s = $%d", k, param))
		args = append(args, v)
		param++
	}

	return q.applyLogDrainPatch(ctx, setClauses, args)
}

// applyLogDrainPatch runs an update of a drain. The first two args are the drain's id and its project's.
func (q *Queries) applyLogDrainPatch(ctx context.Context, setClauses []string, args []any) error {
	// The drain is locked before its cursor, as StopLogDrain does, and read under that lock, so a stop that
	// commits first is seen here as off.
	query := fmt.Sprintf(`
		WITH before AS MATERIALIZED (
			SELECT id, project_id, enabled FROM log_drains WHERE id = $1 AND project_id = $2 FOR NO KEY UPDATE
		), changed AS MATERIALIZED (
			UPDATE log_drains d SET %s
			FROM before b
			WHERE d.id = b.id AND d.project_id = b.project_id
			RETURNING d.id, d.project_id, d.enabled AND NOT b.enabled AS turned_on
		), restarted AS (
			UPDATE log_drain_cursors c
			SET failing_since = NULL, working_since = NULL, stopped_at = NULL, failures = 0, next_attempt_at = NULL
			FROM changed
			WHERE changed.turned_on AND c.project_id = changed.project_id AND c.drain_id = changed.id
		)
		SELECT count(*) FROM changed`, strings.Join(setClauses, ", "))

	var changed int
	if err := q.db.QueryRow(ctx, query, args...).Scan(&changed); err != nil {
		return fmt.Errorf("update log drain: %w", err)
	}
	if changed == 0 {
		return ErrLogDrainNotFound
	}
	return nil
}

// sealLogDrainAuthValue seals an auth_config patch value, which the API passes
// as encoded JSON bytes.
func (q *Queries) sealLogDrainAuthValue(v any) (any, error) {
	var raw []byte
	switch typed := v.(type) {
	case []byte:
		raw = typed
	case json.RawMessage:
		raw = typed
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("marshal log drain auth config: %w", err)
		}
		raw = encoded
	}
	return q.sealLogDrainAuthConfig(raw)
}

func (q *Queries) DeleteLogDrain(ctx context.Context, drainID, projectID string) error {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteLogDrain")
	defer span.End()

	result, err := q.db.Exec(ctx, `DELETE FROM log_drains WHERE id = $1 AND project_id = $2`, drainID, projectID)
	if err != nil {
		return fmt.Errorf("delete log drain: %w", err)
	}
	if result.RowsAffected() == 0 {
		return ErrLogDrainNotFound
	}
	return nil
}
