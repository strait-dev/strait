package triggers

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"strait/internal/domain"
	"strait/internal/runs"
)

var (
	// ErrSourceNotFound means the project has no event source of that name.
	ErrSourceNotFound = errors.New("event source not found")
	// ErrSourceDisabled means the event source takes no events now.
	ErrSourceDisabled = errors.New("event source is disabled")
	// ErrSignatureMissing means the source wants a signature and the request has none.
	ErrSignatureMissing = errors.New("missing signature header")
	// ErrSignatureInvalid means the signature does not fit the payload.
	ErrSignatureInvalid = errors.New("signature validation failed")
	// ErrSignatureReplayed means an event with this signature is stored already.
	ErrSignatureReplayed = errors.New("signature replay rejected")
	// ErrSignatureMisconfigured means the source names only a part of what a signature check needs. It takes no event.
	ErrSignatureMisconfigured = errors.New("signature verification is misconfigured")
	// ErrInFlight means another send of the same event has not ended and may still fail. The same may be sent again.
	ErrInFlight = errors.New("this event is being sent by another request")
)

// InvalidError is a request no retry makes right.
type InvalidError struct{ Field, Message string }

func (e *InvalidError) Error() string { return e.Field + " " + e.Message }

// RefusedError is returned by a Starter whose target takes no run of this event, now or later.
type RefusedError struct {
	// Reason is stored with the event and shown to the sender.
	Reason string
	Err    error
}

func (e *RefusedError) Error() string {
	if e.Err != nil {
		return e.Reason + ": " + e.Err.Error()
	}
	return e.Reason
}

func (e *RefusedError) Unwrap() error { return e.Err }

func refusalReason(err error) (reason string, final bool) {
	if refused, ok := errors.AsType[*RefusedError](err); ok {
		return refused.Reason, true
	}
	if refused, ok := errors.AsType[interface {
		error
		RejectionReason() (string, bool)
	}](err); ok {
		return refused.RejectionReason()
	}
	return runs.RejectionReason(err)
}

const (
	fieldSource    = "source"
	fieldKey       = "key"
	fieldKeyPrefix = "key_prefix"
	fieldAfter     = "after"
	fieldDedupeKey = "dedupe_key"
	fieldPayload   = "payload"
)

func checkSend(req *SendRequest) error {
	if err := checkAddress(req); err != nil {
		return err
	}
	if req.Sender.EnvironmentID != "" && req.Sender.Reaches == nil {
		return errors.New("a sender bound to an environment needs Reaches")
	}
	for _, f := range []struct {
		name, value string
		most        int
	}{
		{fieldKey, req.Key, MaxEventKeyLength},
		{fieldKeyPrefix, req.KeyPrefix, MaxEventKeyLength},
		{fieldAfter, req.After, MaxEventKeyLength},
		{fieldDedupeKey, req.DedupeKey, MaxDedupeKeyLength},
	} {
		if err := checkText(f.name, f.value, f.most); err != nil {
			return err
		}
	}
	if len(req.Payload) > domain.MaxValueSize {
		return &InvalidError{Field: fieldPayload, Message: fmt.Sprintf("must be at most %d bytes", domain.MaxValueSize)}
	}
	if len(req.Payload) > 0 && !json.Valid(req.Payload) {
		return &InvalidError{Field: fieldPayload, Message: "must be JSON"}
	}
	return nil
}

// checkAddress checks which of source, key, key prefix and cursor the request has.
func checkAddress(req *SendRequest) error {
	switch {
	case req.Source == "" && req.Key == "" && req.KeyPrefix == "":
		return &InvalidError{Field: fieldSource, Message: "or key or key_prefix is required"}
	case req.Key != "" && req.KeyPrefix != "":
		return &InvalidError{Field: fieldKeyPrefix, Message: "takes the place of key: send one of the two"}
	case req.After != "" && req.KeyPrefix == "":
		return &InvalidError{Field: fieldAfter, Message: "is the page of a key_prefix"}
	case req.After != "" && req.Source != "":
		return &InvalidError{Field: fieldSource, Message: "belongs to the first page only, which started its runs: leave it out with after"}
	case strings.HasPrefix(req.Key, domain.SpawnAwaitEventKeyPrefix):
		return &InvalidError{Field: fieldKey, Message: serverKeyMessage}
	case strings.HasPrefix(req.KeyPrefix, domain.SpawnAwaitEventKeyPrefix):
		return &InvalidError{Field: fieldKeyPrefix, Message: serverKeyMessage}
	}
	return nil
}

const serverKeyMessage = "must not start with " + domain.SpawnAwaitEventKeyPrefix + ", which names the keys of the server"

func checkText(field, value string, most int) error {
	if len(value) > most {
		return &InvalidError{Field: field, Message: fmt.Sprintf("must be at most %d bytes", most)}
	}
	if !utf8.ValidString(value) || strings.ContainsFunc(value, func(r rune) bool { return r < ' ' }) {
		return &InvalidError{Field: field, Message: "must be UTF-8 without control characters"}
	}
	return nil
}
