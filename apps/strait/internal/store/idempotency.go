package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// IdempotencyStatus represents the result of trying to acquire an idempotency key.
const (
	IdempotencyAcquired = "acquired"                             // We inserted a pending row; caller should execute the handler.
	IdempotencyPending  = string(domain.IdempotencyKeyPending)   // Another request owns the key and is still processing.
	IdempotencyComplete = string(domain.IdempotencyKeyCompleted) // A previous request completed; cached response is available.
	IdempotencyMismatch = "mismatch"                             // The key belongs to a request with another hash.
)

// idempotencyRequestMAC is the form a request hash is stored in. A request body
// can carry a secret value, so the row never holds a hash that can be guessed
// against without the server's encryption key.
func idempotencyRequestMAC(secret, requestHash string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte("strait/idempotency-request-hash\x00"))
	_, _ = mac.Write([]byte(requestHash))
	return hex.EncodeToString(mac.Sum(nil))
}

func (q *Queries) sealRequestHash(requestHash string) string {
	if requestHash == "" {
		return ""
	}
	return idempotencyRequestMAC(q.secretEncryptionKey, requestHash)
}

// sameRequestHash reports whether a stored hash can belong to this request,
// under the current key or one it replaced. A claim or a row without a hash has
// nothing to compare.
func (q *Queries) sameRequestHash(stored, requestHash string) bool {
	if stored == "" || requestHash == "" {
		return true
	}
	keys := q.secretEncryptionKeyCandidates()
	if len(keys) == 0 {
		keys = []string{""}
	}
	return slices.ContainsFunc(keys, func(key string) bool {
		return hmac.Equal([]byte(stored), []byte(idempotencyRequestMAC(key, requestHash)))
	})
}

// idempotencyMaxAttempts bounds the retry budget when Postgres reports a
// transient failure (serialization_failure, deadlock_detected, lock_timeout)
// during the advisory-lock-protected insert path, or when only one of the key's
// two locks was free.
const idempotencyMaxAttempts = 3

// errIdempotencyLockSplit means one of the key's two advisory locks was free and
// the other was not: either two requests with this key took one each, which a
// second try settles, or another key holds one of them.
var errIdempotencyLockSplit = errors.New("idempotency locks are split")

type encryptedIdempotencyResponseBody struct {
	Encrypted bool   `json:"encrypted"`
	Version   int    `json:"version"`
	Body      string `json:"body"`
}

// idempotencyBackoff is the per-attempt base sleep before retrying a
// transient failure. The first attempt has no preceding sleep; the second
// waits 5ms, the third 20ms. Total worst-case retry wait is ~25ms before
// jitter. See idempotencyBackoffWithJitter for the actual sleep duration.
var idempotencyBackoff = [idempotencyMaxAttempts]time.Duration{
	0,
	5 * time.Millisecond,
	20 * time.Millisecond,
}

// idempotencyBackoffJitter is the ±fraction applied to each non-zero
// backoff duration. ±20% breaks up converging retry storms when many
// concurrent requests collide on the same advisory-lock key and all
// receive a transient error at the same instant. Without jitter, all
// retriers would sleep for exactly the same window and re-collide.
const idempotencyBackoffJitter = 0.2

// idempotencyBackoffWithJitter returns the sleep duration for attempt n,
// applying ±idempotencyBackoffJitter to the base value. Attempt 0 always
// returns 0 (no sleep). Uses math/rand/v2 which is goroutine-safe and
// auto-seeded; this is not a security-sensitive RNG so crypto/rand is
// unnecessary overhead.
func idempotencyBackoffWithJitter(attempt int) time.Duration {
	if attempt <= 0 || attempt >= len(idempotencyBackoff) {
		return 0
	}
	base := idempotencyBackoff[attempt]
	if base <= 0 {
		return 0
	}
	delta := (mrand.Float64()*2 - 1) * idempotencyBackoffJitter //nolint:gosec // math/rand/v2 is appropriate for retry jitter; not security-sensitive
	return time.Duration(float64(base) * (1 + delta))
}

// idempotencyAdvisoryKeys derives the two advisory-lock keys of (projectID, key)
// from the two halves of one SHA-256. Length-prefixing each segment removes
// ambiguity from a shared separator byte (e.g., ("a", "b:c") vs ("a:b", "c")).
//
// The advisory-lock space is 64 bits wide and every lock of the database shares
// it, so one lock can be held for another key, or for something else entirely. A
// key counts as held only when both its locks are, which two different keys
// share with a chance of 2^-128. The (project_id, key) primary key decides who
// owns the key in every case; the locks only answer without waiting.
func idempotencyAdvisoryKeys(projectID, key string) [2]int64 {
	h := sha256.New()
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(projectID))) //nolint:gosec // projectID is a bounded identifier (well under 2^32 bytes)
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(projectID))
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(key))) //nolint:gosec // key is request-validated (256-byte cap, well under 2^32)
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(key))
	sum := h.Sum(nil)
	return [2]int64{
		int64(binary.BigEndian.Uint64(sum[:8])),   //nolint:gosec // intentional truncation to advisory-lock key space
		int64(binary.BigEndian.Uint64(sum[8:16])), //nolint:gosec // intentional truncation to advisory-lock key space
	}
}

// logIdempotencyRollbackErr emits a structured warning when a deferred
// tx.Rollback returns a non-nil error that isn't pgx.ErrTxClosed
// (already-committed transactions report ErrTxClosed on Rollback, which is
// the expected no-op path and not worth logging).
func logIdempotencyRollbackErr(err error) {
	if err == nil || errors.Is(err, pgx.ErrTxClosed) {
		return
	}
	slog.Warn("failed to rollback idempotency transaction", "error", err)
}

// isIdempotencyTransientError reports whether err is a Postgres transient
// failure that we retry: serialization_failure (40001), deadlock_detected
// (40P01), or lock_timeout (55P03).
func isIdempotencyTransientError(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.Code {
	case "40001", pgDeadlockDetected, pgLockNotAvailable:
		return true
	}
	return false
}

// TryAcquireIdempotencyKey attempts to claim an idempotency key for exclusive
// processing. If the key does not exist, a pending row is inserted and
// "acquired" is returned. If the key exists and is completed, the cached
// response is returned. If the key exists and is pending, "pending" is
// returned (caller should respond 409). A claim carries the hash of its
// request, "" when there is none to compare; a live key that another hash
// claimed answers "mismatch" and none of its response.
//
// The request that takes a key holds the key's advisory locks until its
// transaction ends, and its pending row is invisible to others until then. A
// request that finds the locks taken does not wait, which would hold a
// connection for as long as the first request runs: it answers from the committed
// row, or "pending" when there is none. Transient failures (40001/40P01/55P03)
// are retried up to idempotencyMaxAttempts times.
func (q *Queries) TryAcquireIdempotencyKey(ctx context.Context, scope ProjectScope, key, requestHash string, ttl time.Duration) (outcome string, code int, headers http.Header, body []byte, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TryAcquireIdempotencyKey")
	defer span.End()

	answer, err := q.acquireIdempotencyKey(ctx, scope, key, requestHash, ttl)
	if err != nil {
		return "", 0, nil, nil, err
	}
	return answer.status, answer.code, answer.headers, answer.body, nil
}

//nolint:gocognit // the retry and backoff arms stay on one locked path
func (q *Queries) acquireIdempotencyKey(ctx context.Context, scope ProjectScope, key, requestHash string, ttl time.Duration) (idempotencyAnswer, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return idempotencyAnswer{}, fmt.Errorf("idempotency acquire: %w", err)
	}

	beginner, ok := q.db.(TxBeginner)
	if !ok {
		return idempotencyAnswer{}, errors.New("idempotency acquire requires transactional database handle")
	}

	claim := idempotencyClaim{
		key:         key,
		requestHash: requestHash,
		locks:       idempotencyAdvisoryKeys(projectID, key),
		expiresAt:   time.Now().Add(ttl),
	}

	var lastErr error
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for attempt := range idempotencyMaxAttempts {
		if attempt > 0 {
			delay := idempotencyBackoffWithJitter(attempt)
			if timer == nil {
				timer = time.NewTimer(delay)
			} else {
				timer.Reset(delay)
			}
			select {
			case <-ctx.Done():
				return idempotencyAnswer{}, ctx.Err()
			case <-timer.C:
			}
		}
		// Locks that stay split belong to another key, so the last attempt goes
		// on to the primary key instead of refusing a key nobody holds.
		claim.allowSplit = attempt == idempotencyMaxAttempts-1
		answer, err := q.tryAcquireWithAdvisoryLock(ctx, beginner, projectID, claim)
		if err == nil {
			return answer, nil
		}
		if !errors.Is(err, errIdempotencyLockSplit) && !isIdempotencyTransientError(err) {
			return idempotencyAnswer{}, err
		}
		lastErr = err
	}
	return idempotencyAnswer{}, fmt.Errorf("idempotency acquire: retries exhausted: %w", lastErr)
}

// idempotencyClaim is one request's attempt to take a key. Its project travels
// beside it as a plain argument, where TestScopedWritesBind follows it.
type idempotencyClaim struct {
	key, requestHash string
	locks            [2]int64
	expiresAt        time.Time
	// allowSplit goes on with only one of the two locks.
	allowSplit bool
}

// idempotencyAnswer is what a request with a key is told. Only a completed key
// carries a response.
type idempotencyAnswer struct {
	status  string
	code    int
	headers http.Header
	body    []byte
	// inFlight means the request that has the key has not committed, so its work may still be undone.
	inFlight bool
}

func (q *Queries) tryAcquireWithAdvisoryLock(ctx context.Context, beginner TxBeginner, projectID string, claim idempotencyClaim) (idempotencyAnswer, error) {
	tx, err := beginner.Begin(ctx)
	if err != nil {
		return idempotencyAnswer{}, fmt.Errorf("begin idempotency tx: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		logIdempotencyRollbackErr(tx.Rollback(ctx))
	}()

	answer, err := q.claimIdempotencyKey(ctx, tx, projectID, claim)
	if err != nil {
		return idempotencyAnswer{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return idempotencyAnswer{}, fmt.Errorf("commit idempotency claim: %w", err)
	}
	committed = true
	return answer, nil
}

// claimIdempotencyKey takes the key on tx, or answers for the request that has
// it. The locks it takes last until the outermost transaction ends.
func (q *Queries) claimIdempotencyKey(ctx context.Context, tx pgx.Tx, projectID string, claim idempotencyClaim) (idempotencyAnswer, error) {
	sealedHash := q.sealRequestHash(claim.requestHash)
	var first, second, inserted bool
	if err := tx.QueryRow(ctx, claimIdempotencyKeySQL,
		claim.locks[0], claim.locks[1], claim.allowSplit, projectID, claim.key, claim.expiresAt, sealedHash,
	).Scan(&first, &second, &inserted); err != nil {
		return idempotencyAnswer{}, fmt.Errorf("claim idempotency key: %w", err)
	}
	if inserted {
		return idempotencyAnswer{status: IdempotencyAcquired}, nil
	}
	if first != second && !claim.allowSplit {
		return idempotencyAnswer{}, errIdempotencyLockSplit
	}

	// A row has the key, or another request does. That request may only be replaying the
	// response, so a committed row answers for both. This is a new statement: its snapshot is
	// taken after the locks, so it sees what their last holder committed.
	answer, found, err := q.getIdempotencyKey(ctx, tx, projectID, claim)
	if err != nil || found {
		return answer, err
	}
	if !first && !second {
		// Without a committed row the other request is still running.
		return idempotencyAnswer{status: IdempotencyPending, inFlight: true}, nil
	}
	// The existing row has expired. The advisory locks keep this serialized;
	// replace the stale row in-place.
	status, err := replaceExpiredIdempotencyRow(ctx, tx, projectID, claim.key, sealedHash, claim.expiresAt)
	if err != nil {
		return idempotencyAnswer{}, err
	}
	return idempotencyAnswer{status: status}, nil
}

// claimIdempotencyKeySQL takes the two locks of a key and, holding them, inserts its pending row
// unless a row has the key. A request that does not get the locks inserts nothing, so it never
// waits for the row of a request that is still running.
const claimIdempotencyKeySQL = `
	WITH lock AS MATERIALIZED (
		SELECT pg_try_advisory_xact_lock($1) AS first, pg_try_advisory_xact_lock($2) AS second
	), inserted AS (
		INSERT INTO idempotency_keys (project_id, key, status, expires_at, request_hash)
		SELECT $4, $5, 'pending', $6::timestamptz, NULLIF($7, '')
		FROM lock
		WHERE (lock.first AND lock.second) OR ($3::boolean AND (lock.first OR lock.second))
		ON CONFLICT (project_id, key) DO NOTHING
		RETURNING 1
	)
	SELECT lock.first, lock.second, EXISTS (SELECT 1 FROM inserted) FROM lock`

// getIdempotencyKey answers from the committed row of a key. found is false
// when there is no live row.
func (q *Queries) getIdempotencyKey(ctx context.Context, tx pgx.Tx, projectID string, claim idempotencyClaim) (answer idempotencyAnswer, found bool, err error) {
	var responseStatus *int
	var responseHeaders, responseBody []byte
	var storedHash string
	err = tx.QueryRow(ctx, `
		SELECT status, response_status, response_headers, response_body, COALESCE(request_hash, '')
		FROM idempotency_keys
		WHERE project_id = $1 AND key = $2 AND expires_at > NOW()`,
		projectID, claim.key,
	).Scan(&answer.status, &responseStatus, &responseHeaders, &responseBody, &storedHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return idempotencyAnswer{}, false, nil
	}
	if err != nil {
		return idempotencyAnswer{}, false, fmt.Errorf("select idempotency key: %w", err)
	}
	if !q.sameRequestHash(storedHash, claim.requestHash) {
		return idempotencyAnswer{status: IdempotencyMismatch}, true, nil
	}
	if responseStatus != nil {
		answer.code = *responseStatus
	}
	if answer.headers, err = unmarshalIdempotencyHeaders(responseHeaders); err != nil {
		return idempotencyAnswer{}, false, fmt.Errorf("decode idempotency headers: %w", err)
	}
	if answer.body, err = q.decryptIdempotencyResponseBody(responseBody); err != nil {
		return idempotencyAnswer{}, false, fmt.Errorf("decode idempotency response body: %w", err)
	}
	return answer, true, nil
}

// replaceExpiredIdempotencyRow handles the rare race where the SELECT inside
// claimIdempotencyKey found no live row (the existing entry expired
// between the INSERT and SELECT). The advisory locks keep this serialized:
// delete the stale row in-place and re-attempt the INSERT. Returns
// IdempotencyAcquired on insert win, IdempotencyPending when a concurrent
// winner inserted ahead of us, or an error otherwise. The caller is
// responsible for committing the transaction on a nil error return.
func replaceExpiredIdempotencyRow(ctx context.Context, tx pgx.Tx, projectID, key, sealedHash string, expiresAt time.Time) (string, error) {
	if _, err := tx.Exec(ctx, `
		DELETE FROM idempotency_keys
		WHERE project_id = $1 AND key = $2 AND expires_at <= NOW()`,
		projectID, key,
	); err != nil {
		return "", fmt.Errorf("delete expired idempotency key: %w", err)
	}
	var insertedExpires time.Time
	err := tx.QueryRow(ctx, `
		INSERT INTO idempotency_keys (project_id, key, status, expires_at, request_hash)
		VALUES ($1, $2, 'pending', $3, NULLIF($4, ''))
		ON CONFLICT (project_id, key) DO NOTHING
		RETURNING expires_at`,
		projectID, key, expiresAt, sealedHash,
	).Scan(&insertedExpires)
	if err == nil {
		return IdempotencyAcquired, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return IdempotencyPending, nil
	}
	return "", fmt.Errorf("retry insert idempotency key: %w", err)
}

// CompleteIdempotencyKey updates a pending idempotency key with the handler's response.
// responseHeaders may be nil for legacy callers that have no header
// snapshot to memoize; the column will be NULL and replays will fall
// back to whatever Content-Type the middleware computes. New code paths
// must always pass the captured headers so spec-compliant replay works.
func (q *Queries) CompleteIdempotencyKey(ctx context.Context, scope ProjectScope, key string, responseStatus int, responseHeaders http.Header, responseBody []byte) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CompleteIdempotencyKey")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("complete idempotency key: %w", err)
	}

	hdrJSON, err := marshalIdempotencyHeaders(responseHeaders)
	if err != nil {
		return fmt.Errorf("encode idempotency headers: %w", err)
	}
	bodyJSON, err := q.encryptIdempotencyResponseBody(responseBody)
	if err != nil {
		return fmt.Errorf("encode idempotency response body: %w", err)
	}

	return Defer(ctx, q.db, Deferred{
		SQL: `
		UPDATE idempotency_keys
		SET status = 'completed', response_status = $3, response_headers = $4, response_body = $5
		WHERE project_id = $1 AND key = $2 AND status = 'pending'`,
		Args:   []any{projectID, key, responseStatus, hdrJSON, bodyJSON},
		Failed: func(err error) error { return fmt.Errorf("complete idempotency key: %w", err) },
	})
}

func (q *Queries) encryptIdempotencyResponseBody(body []byte) ([]byte, error) {
	if len(body) == 0 {
		return nil, nil
	}
	if q.secretEncryptionKey == "" {
		return nil, errors.New("secret encryption key is required")
	}
	enc, err := q.secretEncryptor()
	if err != nil {
		return nil, err
	}
	ciphertext, err := enc.Encrypt(body)
	if err != nil {
		return nil, err
	}
	return json.Marshal(encryptedIdempotencyResponseBody{
		Encrypted: true,
		Version:   1,
		Body:      base64.StdEncoding.EncodeToString(ciphertext),
	})
}

func (q *Queries) decryptIdempotencyResponseBody(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	// Encrypted bodies are a JSON object emitted by encryptIdempotencyResponseBody
	// carrying "encrypted":true. Detect by strict decode, not a substring match:
	// a legacy/plaintext body that is non-JSON, or JSON that merely contains the
	// word "encrypted", must pass through untouched rather than being misparsed
	// (which previously corrupted the replay or returned an error).
	var wrapper encryptedIdempotencyResponseBody
	// A non-JSON body, or JSON not flagged encrypted:true, is a legacy/plaintext
	// response returned verbatim. The unmarshal error is intentionally swallowed:
	// surfacing it would corrupt the idempotent replay of a valid plaintext body
	// that merely fails JSON parsing.
	if err := json.Unmarshal(raw, &wrapper); err != nil || !wrapper.Encrypted {
		return raw, nil //nolint:nilerr // intentional: malformed/plaintext body passes through as plaintext
	}
	if wrapper.Version != 1 {
		return nil, fmt.Errorf("unsupported encrypted body version %d", wrapper.Version)
	}
	if q.secretEncryptionKey == "" {
		return nil, errors.New("secret encryption key is required")
	}
	ciphertext, err := base64.StdEncoding.DecodeString(wrapper.Body)
	if err != nil {
		return nil, fmt.Errorf("decode encrypted body: %w", err)
	}
	enc, err := q.secretEncryptor()
	if err != nil {
		return nil, err
	}
	return enc.Decrypt(ciphertext)
}

// marshalIdempotencyHeaders serializes an http.Header to JSON for the
// response_headers column. Returns nil for empty inputs so the column
// stores NULL rather than {}.
func marshalIdempotencyHeaders(h http.Header) ([]byte, error) {
	if len(h) == 0 {
		return nil, nil
	}
	safe := sanitizeIdempotencyHeaders(h)
	if len(safe) == 0 {
		return nil, nil
	}
	return json.Marshal(safe)
}

// unmarshalIdempotencyHeaders parses the response_headers JSONB into an
// http.Header. NULL or empty input returns nil (the caller must tolerate
// pre-migration rows that have no header snapshot).
func unmarshalIdempotencyHeaders(raw []byte) (http.Header, error) {
	if len(raw) == 0 {
		return nil, nil //nolint:nilnil // No stored headers is a nil header map.
	}
	var h http.Header
	if err := json.Unmarshal(raw, &h); err != nil {
		return nil, err
	}
	return sanitizeIdempotencyHeaders(h), nil
}

func sanitizeIdempotencyHeaders(h http.Header) http.Header {
	out := make(http.Header, len(h))
	for key, values := range h {
		switch http.CanonicalHeaderKey(key) {
		// Credentials/cookies: never persist or replay.
		case "Set-Cookie", "Set-Cookie2", "Authorization", "Proxy-Authorization":
			continue
		// Hop-by-hop headers: meaningful only for the original connection. A
		// replayed Transfer-Encoding/Connection that no longer matches the actual
		// body framing corrupts the response through a reverse proxy.
		case "Transfer-Encoding", "Connection", "Keep-Alive", "Te", "Trailer", "Upgrade", "Proxy-Connection":
			continue
		// CORS/negotiation headers are request-origin specific; replaying a stored
		// value to a different origin would emit an incorrect access decision.
		case "Access-Control-Allow-Origin", "Access-Control-Allow-Credentials",
			"Access-Control-Allow-Methods", "Access-Control-Allow-Headers",
			"Access-Control-Expose-Headers", "Access-Control-Max-Age", "Vary":
			continue
		default:
			out[key] = append([]string(nil), values...)
		}
	}
	return out
}

// DeleteIdempotencyKey removes a single idempotency key. Used to clean up
// pending rows after handler errors or panics.
func (q *Queries) DeleteIdempotencyKey(ctx context.Context, scope ProjectScope, key string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteIdempotencyKey")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("delete idempotency key: %w", err)
	}

	tag, err := q.db.Exec(ctx, `DELETE FROM idempotency_keys WHERE project_id = $1 AND key = $2`, projectID, key)
	if err != nil {
		return 0, fmt.Errorf("delete idempotency key: %w", err)
	}
	return tag.RowsAffected(), nil
}

// idempotencyDeleteBatch is the LIMIT of one delete of expired keys.
const idempotencyDeleteBatch = 10000

// CleanExpiredIdempotencyKeys removes idempotency keys that have passed their TTL.
// Deletes in batches of 10000 to avoid holding table-level locks for extended periods.
// The sweep crosses projects, so only a background job can run it.
func (q *Queries) CleanExpiredIdempotencyKeys(ctx context.Context, system SystemScope) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CleanExpiredIdempotencyKeys")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("clean expired idempotency keys: %w", err)
	}

	var total int64
	for {
		tag, err := q.db.Exec(ctx, `
			DELETE FROM idempotency_keys WHERE ctid IN (
				SELECT ctid FROM idempotency_keys WHERE expires_at < NOW() LIMIT 10000
			)`)
		if err != nil {
			return total, fmt.Errorf("clean expired idempotency keys: %w", err)
		}
		n := tag.RowsAffected()
		total += n
		if n < idempotencyDeleteBatch {
			break
		}
	}
	return total, nil
}
