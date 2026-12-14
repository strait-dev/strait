package api

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/runs"
)

// dependencyKeyMetadata is the run metadata that pairs a run with the upstream
// runs its job depends on.
const dependencyKeyMetadata = "dependency_key"

func ensureJobTriggerable(job *domain.Job) error {
	return triggerRunsAPIError(runs.CheckJob(job))
}

func (s *Server) validateTriggerJobInput(input *TriggerJobInput, req *TriggerRequest) error {
	if err := s.validate.Struct(req); err != nil {
		return newValidationError(err)
	}
	if err := validateTriggerTraceHeaders(input); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if err := validatePayloadSize(req.Payload); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if err := validateTriggerTags(req.Tags); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if err := validateTriggerScheduledAt(req.ScheduledAt); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	return nil
}

// checkAttemptTimeout refuses an attempt timeout asked for a run of job that is negative or
// longer than the job's own, or that the run timeout of the run would never let an attempt
// reach. field names the value in the error.
func checkAttemptTimeout(field string, job *domain.Job, timeoutSecs, runTimeoutSecs int) error {
	if timeoutSecs < 0 {
		return huma.Error400BadRequest(field + " must not be negative")
	}
	if timeoutSecs > job.TimeoutSecs {
		return huma.Error400BadRequest(fmt.Sprintf("%s must not exceed the job's timeout of %d seconds", field, job.TimeoutSecs))
	}
	limit := cmp.Or(runTimeoutSecs, job.RunTimeoutSecs)
	if limit > 0 && timeoutSecs > limit {
		return huma.Error400BadRequest(fmt.Sprintf("%s must not exceed the run timeout of %d seconds", field, limit))
	}
	return nil
}

// A schedule recognizes its own fires by what it writes on their runs, so a
// caller who could write the same would stop a scheduled run from starting.
const (
	triggerScheduleTagPrefix = "cron_"
	triggerScheduleKeyPrefix = "schedule:"
)

// validateTriggerTags checks the tags a caller puts on a run.
func validateTriggerTags(tags map[string]string) error {
	for key := range tags {
		if strings.HasPrefix(key, triggerScheduleTagPrefix) {
			return fmt.Errorf("tag keys starting with %q are reserved for scheduled runs", triggerScheduleTagPrefix)
		}
	}
	return validateTags(tags)
}

// validateTriggerCallerKey checks an idempotency key a caller chose.
func validateTriggerCallerKey(key string) error {
	if len(key) > maxIdempotencyKeyLength {
		return fmt.Errorf("idempotency key must be %d characters or fewer", maxIdempotencyKeyLength)
	}
	if strings.HasPrefix(key, triggerScheduleKeyPrefix) {
		return fmt.Errorf("idempotency keys starting with %q are reserved for scheduled runs", triggerScheduleKeyPrefix)
	}
	return nil
}

func validateTriggerScheduledAt(scheduledAt *time.Time) error {
	if scheduledAt == nil {
		return nil
	}
	delay := time.Until(*scheduledAt)
	if delay < 0 {
		return errors.New("scheduled_at must not be in the past")
	}
	if delay > 30*24*time.Hour {
		return errors.New("scheduled_at cannot exceed 30 days from now")
	}
	return nil
}

const canonicalEmptyPayloadHash = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"

func canonicalizePayload(payload json.RawMessage) (body json.RawMessage, digest string, err error) {
	if len(payload) == 0 || (len(payload) == 2 && payload[0] == '{' && payload[1] == '}') {
		return json.RawMessage(`{}`), canonicalEmptyPayloadHash, nil
	}
	if !json.Valid(payload) {
		return canonicalizePayloadSlow(payload)
	}

	canonical, err := appendCanonicalRawJSON(make([]byte, 0, len(payload)), payload)
	if err != nil {
		return canonicalizePayloadSlow(payload)
	}

	hash := sha256.Sum256(canonical)
	var hashHex [sha256.Size * 2]byte
	hex.Encode(hashHex[:], hash[:])
	return canonical, string(hashHex[:]), nil
}

func canonicalizePayloadSlow(payload json.RawMessage) (body json.RawMessage, digest string, err error) {
	var v any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&v); err != nil {
		return nil, "", err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, "", errors.New("payload must contain a single JSON value")
	}

	canonical, err := json.Marshal(v)
	if err != nil {
		return nil, "", err
	}

	hash := sha256.Sum256(canonical)
	var hashHex [sha256.Size * 2]byte
	hex.Encode(hashHex[:], hash[:])
	return canonical, string(hashHex[:]), nil
}

func appendCanonicalJSONString(dst []byte, s string) []byte {
	for i := range len(s) {
		c := s[i]
		if c < 0x20 || c == '\\' || c == '"' || c == '<' || c == '>' || c == '&' || c >= utf8.RuneSelf {
			quoted, _ := json.Marshal(s) //nolint:errchkjson // A string always marshals.
			return append(dst, quoted...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, s...)
	dst = append(dst, '"')
	return dst
}
