package rest

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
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

// validateTriggerRequest checks the struct-level bounds of a trigger without
// the reflection-based validator, which dominates bulk trigger intake.
//
//nolint:gocyclo,cyclop // one bound check per public field keeps the order explicit
func validateTriggerRequest(req *TriggerRequest) error {
	var details []string
	if req.Priority < 0 {
		details = append(details, "priority: failed on 'min'")
	} else if req.Priority > triggerMaxPriority {
		details = append(details, "priority: failed on 'max'")
	}
	if req.TTLSecs != nil {
		switch {
		case *req.TTLSecs < 0:
			details = append(details, "ttl_secs: failed on 'min'")
		case *req.TTLSecs > triggerMaxTTLSecs:
			details = append(details, "ttl_secs: failed on 'max'")
		}
	}
	if utf8.RuneCountInString(req.ConcurrencyKey) > triggerMaxKeyLen {
		details = append(details, "concurrency_key: failed on 'max'")
	}
	if utf8.RuneCountInString(req.DebounceKey) > triggerMaxKeyLen {
		details = append(details, "debounce_key: failed on 'max'")
	}
	if utf8.RuneCountInString(req.BatchKey) > triggerMaxKeyLen {
		details = append(details, "batch_key: failed on 'max'")
	}
	switch {
	case req.MaxAttempts < 0:
		details = append(details, "max_attempts: failed on 'min'")
	case req.MaxAttempts > triggerMaxAttempts:
		details = append(details, "max_attempts: failed on 'max'")
	}
	if req.RunTimeoutSecs < 0 {
		details = append(details, "run_timeout_secs: failed on 'min'")
	} else if req.RunTimeoutSecs > triggerMaxTTLSecs {
		details = append(details, "run_timeout_secs: failed on 'max'")
	}
	if req.Version < 0 {
		details = append(details, "version: failed on 'min'")
	}
	if len(details) == 0 {
		return nil
	}
	return &typedAPIError{
		status: http.StatusUnprocessableEntity,
		apiError: APIError{
			Code:    ErrorCodeValidationFailed,
			Message: "validation failed",
			Details: details,
		},
	}
}

func (s *Server) validateTriggerJobInput(input *TriggerJobInput, req *TriggerRequest) error {
	if err := validateTriggerRequest(req); err != nil {
		return err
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

const (
	canonicalEmptyPayloadHash  = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
	maxTriggerPayloadJSONDepth = 128
)

var canonicalEmptyPayload = json.RawMessage("{}")

func canonicalizePayload(payload json.RawMessage) (body json.RawMessage, digest string, err error) {
	if len(payload) == 0 || (len(payload) == 2 && payload[0] == '{' && payload[1] == '}') {
		return canonicalEmptyPayload, canonicalEmptyPayloadHash, nil
	}
	if payloadJSONDepth(payload) > maxTriggerPayloadJSONDepth {
		return nil, "", fmt.Errorf("payload nests deeper than %d levels", maxTriggerPayloadJSONDepth)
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

// payloadJSONDepth returns the deepest object or array nesting in one pass,
// ignoring brackets inside strings. It bounds recursion before gjson parsing.
func payloadJSONDepth(raw []byte) int {
	depth, deepest := 0, 0
	inString, escaped := false, false
	for _, c := range raw {
		if inString {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > deepest {
				deepest = depth
			}
		case '}', ']':
			depth--
		}
	}
	return deepest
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
