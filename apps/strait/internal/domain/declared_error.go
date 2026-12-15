package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// MaxDeclaredErrorBytes is the most the type, the message and the data of a DeclaredError may
// have together.
const MaxDeclaredErrorBytes = 64 << 10

const declaredErrorTypeLength = 128

var declaredErrorType = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.:-]*$`)

// ErrInvalidDeclaredError reports an error document that is not a DeclaredError. The failure it
// came with counts as one that nothing was declared about.
var ErrInvalidDeclaredError = errors.New("invalid declared error")

// DeclaredError is a failure customer code gave a type and said whether to retry, in place of
// leaving that to the status of the answer. One that is not retried is an expected end: its run
// ends failed and needs no review. One that is retried follows the retry policy.
type DeclaredError struct {
	// Type is the name customer code gave this class of error, such as "card_declined".
	Type    string `json:"type"`
	Message string `json:"message,omitempty"`
	// Retry says whether another attempt can help. Nil means yes.
	Retry *bool `json:"retry,omitempty"`
	// RetryAfterMs is the shortest time before the next attempt, or zero.
	RetryAfterMs int64 `json:"retry_after_ms,omitempty"`
	// Data is any JSON value that customer code attached.
	Data json.RawMessage `json:"data,omitempty"`
}

// NewDeclaredError returns a copy of e that can be stored, or ErrInvalidDeclaredError.
func NewDeclaredError(e DeclaredError) (*DeclaredError, error) {
	switch {
	case len(e.Type) > declaredErrorTypeLength || !declaredErrorType.MatchString(e.Type):
		return nil, fmt.Errorf("%w: type must be a name of at most %d letters, digits, or _ . : -", ErrInvalidDeclaredError, declaredErrorTypeLength)
	case e.RetryAfterMs < 0:
		return nil, fmt.Errorf("%w: retry_after_ms must not be negative", ErrInvalidDeclaredError)
	case !utf8.ValidString(e.Message) || strings.Contains(e.Message, "\x00"):
		return nil, fmt.Errorf("%w: message is not text", ErrInvalidDeclaredError)
	case len(e.Type)+len(e.Message)+len(e.Data) > MaxDeclaredErrorBytes:
		return nil, fmt.Errorf("%w: larger than %d bytes", ErrInvalidDeclaredError, MaxDeclaredErrorBytes)
	}
	if len(e.Data) > 0 {
		data, err := storableJSON(e.Data)
		if err != nil {
			return nil, fmt.Errorf("%w: data: %w", ErrInvalidDeclaredError, err)
		}
		e.Data = data
	}
	return &e, nil
}

// Error returns the type and the message.
func (e *DeclaredError) Error() string {
	if e.Message == "" {
		return e.Type
	}
	return e.Type + ": " + e.Message
}

// Retries reports whether the error follows the retry policy.
func (e *DeclaredError) Retries() bool { return e.Retry == nil || *e.Retry }

// RetryAfter is the delay the error asks for before the next attempt.
func (e *DeclaredError) RetryAfter() time.Duration {
	return time.Duration(min(e.RetryAfterMs, MaxRetryDelaySecs*int64(time.Second/time.Millisecond))) * time.Millisecond
}

// ParseDeclaredError reads the JSON form of a DeclaredError.
func ParseDeclaredError(raw []byte) (*DeclaredError, error) {
	var declared DeclaredError
	if err := json.Unmarshal(raw, &declared); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidDeclaredError, err)
	}
	return NewDeclaredError(declared)
}

// maxDeclaredDataDepth keeps the value far inside what the JSON parser of Postgres can nest.
const maxDeclaredDataDepth = 100

var errNotStorable = errors.New("not a value that can be stored")

// storableJSON returns raw as a value Postgres takes. The write that ends the attempt carries it,
// so a value that only fails there would cost the run that write: jsonb refuses a NUL, half of a
// surrogate pair, and a number without end, all of which are valid JSON.
func storableJSON(raw []byte) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if decoder.More() || !storableValue(value, 0) {
		return nil, errNotStorable
	}
	return json.Marshal(value)
}

func storableValue(value any, depth int) bool {
	if depth > maxDeclaredDataDepth {
		return false
	}
	switch typed := value.(type) {
	case string:
		return !strings.Contains(typed, "\x00")
	case json.Number:
		_, err := typed.Float64()
		return err == nil
	case []any:
		for _, item := range typed {
			if !storableValue(item, depth+1) {
				return false
			}
		}
	case map[string]any:
		for key, item := range typed {
			if strings.Contains(key, "\x00") || !storableValue(item, depth+1) {
				return false
			}
		}
	}
	return true
}
