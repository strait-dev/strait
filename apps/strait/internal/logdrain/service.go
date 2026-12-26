package logdrain

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/publicid"
)

// minRedactedSecretLen keeps very short values from blanking unrelated text.
const minRedactedSecretLen = 4

// protectedHeaders are HTTP headers that must not be overridden by
// user-provided auth config to prevent request smuggling and
// header injection attacks.
var protectedHeaders = map[string]bool{
	"host":              true,
	"content-length":    true,
	"content-type":      true,
	"transfer-encoding": true,
	"connection":        true,
	"upgrade":           true,
	"te":                true,
	"trailer":           true,
}

// IsProtectedHeader reports whether a user-provided auth config may not set
// the named header. Names are compared case-insensitively.
func IsProtectedHeader(name string) bool {
	return protectedHeaders[strings.ToLower(name)]
}

// jsonMarshal is the JSON marshaling function, replaceable in tests.
var jsonMarshal = json.Marshal

// drainDedupeHeader carries the delivery token. Every attempt to send the same
// batch of events to the same drain carries the same value, so a receiver that
// already stored the batch can drop the repeat.
const drainDedupeHeader = "Idempotency-Key"

// drainStatusError is a drain endpoint answer that is not a success.
type drainStatusError struct {
	statusCode int
}

func (e *drainStatusError) Error() string {
	return fmt.Sprintf("drain endpoint returned %d", e.statusCode)
}

// permanent reports whether sending the same batch again cannot succeed: a
// client error other than 408 and 429, or a redirect (which is never followed).
func (e *drainStatusError) permanent() bool {
	switch {
	case e.statusCode == http.StatusRequestTimeout, e.statusCode == http.StatusTooManyRequests:
		return false
	case e.statusCode >= 400 && e.statusCode < 500:
		return true
	case e.statusCode >= 300 && e.statusCode < 400:
		return true
	default:
		return false
	}
}

// endpointRejectedError is an endpoint the SSRF guard does not let through, or
// whose name does not resolve.
type endpointRejectedError struct{ cause error }

func (e *endpointRejectedError) Error() string { return "drain endpoint rejected: " + e.cause.Error() }
func (e *endpointRejectedError) Unwrap() error { return e.cause }

// publicReason is the error a project may read. It says what kind of failure it
// was and nothing of what the network answered: the text of a connection error
// names the address a host resolves to inside the operator's network.
func publicReason(err error) string {
	if err == nil {
		return ""
	}
	if status, ok := errors.AsType[*drainStatusError](err); ok {
		return fmt.Sprintf("the endpoint answered %d", status.statusCode)
	}
	if _, ok := errors.AsType[*endpointRejectedError](err); ok {
		return "the address of the endpoint does not resolve or is not allowed"
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return "the endpoint did not answer in time"
	}
	return "could not connect to the endpoint"
}

// Service dispatches run events to log drain endpoints.
type Service struct {
	client      *http.Client
	retryDelays []time.Duration
	sleep       func(ctx context.Context, d time.Duration) error
	// validate is the SSRF check of a drain endpoint, run before every send. The
	// transport runs its own check again on each dial.
	validate func(ctx context.Context, endpoint string) error
}

// NewService returns a Service whose drains reach the destinations guard lets
// through. The server passes the guard that allows the private destinations an
// operator listed in LOG_DRAIN_ALLOWED_PRIVATE_HOSTS (httputil.Allowing), so a
// collector inside the network is reachable and everything else stays refused.
// A name that later resolves outside the list is still refused, because the
// check runs on every dial. It affects log drains only: the webhook, dispatch,
// and notification senders keep their own guard.
func NewService(guard httputil.Guard) *Service {
	return &Service{
		validate: guard.Validate,
		client: &http.Client{
			Timeout:   10 * time.Second,
			Transport: httputil.NewExternalTransport(guard),
			// Refuse to follow redirects: the drain endpoint URL was
			// validated against the SSRF allowlist, but a redirect
			// target has not been. Following would let a compromised
			// drain pivot us to internal services (cloud metadata,
			// localhost admin endpoints, etc.).
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// WithRetryBackoff makes one DrainRunEvents call retry a timeout, a connection
// failure, a 5xx, a 408, or a 429 after each delay in turn. A delay list of n
// entries allows n retries. Without it a call makes a single attempt and the
// worker retries on its next tick.
func (s *Service) WithRetryBackoff(delays ...time.Duration) *Service {
	s.retryDelays = append([]time.Duration(nil), delays...)
	return s
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// drainDedupeToken is stable for a drain and an ordered batch of events, so a
// redelivery of the same batch is recognizable and a different batch is not.
func drainDedupeToken(drainID string, events []domain.RunEvent) string {
	h := sha256.New()
	h.Write([]byte(drainID))
	h.Write([]byte{0})
	for i := range events {
		h.Write([]byte(events[i].ID))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// drainLine is one line of a drain's request: an entry of a run's timeline and, after its fields, the event that
// announced the run's end. The lines of one run name the same event.
type drainLine struct {
	domain.RunEvent

	EventID string `json:"event_id,omitempty"`
	Seq     int64  `json:"seq,omitempty"`
	Version int    `json:"version,omitempty"`
}

func newDrainLine(item *domain.LogDrainEvent) drainLine {
	event := item.Event
	event.ID = publicid.Encode(domain.IDPrefixRunEvent, event.ID)
	event.RunID = publicid.Encode(domain.IDPrefixRun, event.RunID)
	return drainLine{
		RunEvent: event, EventID: domain.PublicEventID(item.EventID), Seq: item.EventSeq, Version: item.EventVersion,
	}
}

// DrainRunEvents is DrainBatch for events that no outbox event announced.
func (s *Service) DrainRunEvents(ctx context.Context, drain *domain.LogDrain, events []domain.RunEvent) error {
	return s.DrainBatch(ctx, drain, lo.Map(events, func(event domain.RunEvent, _ int) domain.LogDrainEvent {
		return domain.LogDrainEvent{Event: event}
	}))
}

// DrainBatch sends a batch of events to the drain endpoint, in the shape of the
// drain's type and in as many requests as the vendor's limits ask for. It ends at
// the first request that fails, and the whole batch is then sent again, each
// request with the token it had. Errors never carry the drain's credentials or
// URL query.
func (s *Service) DrainBatch(ctx context.Context, drain *domain.LogDrain, batch []domain.LogDrainEvent) error {
	if err := s.validate(ctx, drain.EndpointURL); err != nil {
		return redactDrainError(drain, &endpointRejectedError{cause: err})
	}

	parts, err := drainParts(drain.DrainType, batch, time.Now())
	if err != nil {
		return err
	}
	for _, part := range parts {
		if err := s.sendPart(ctx, drain, part); err != nil {
			return err
		}
	}
	return nil
}

// sendPart makes one request, with the retries of WithRetryBackoff.
func (s *Service) sendPart(ctx context.Context, drain *domain.LogDrain, part drainPart) error {
	payload, token := part.payload, drainDedupeToken(drain.ID, part.events)
	sleep := s.sleep
	if sleep == nil {
		sleep = sleepContext
	}

	var sendErr error
	for attempt := 0; ; attempt++ {
		sendErr = s.sendOnce(ctx, drain, payload, token)
		if sendErr == nil {
			return nil
		}
		if attempt >= len(s.retryDelays) || !drainErrorRetryable(ctx, sendErr) {
			return redactDrainError(drain, sendErr)
		}
		if err := sleep(ctx, s.retryDelays[attempt]); err != nil {
			return redactDrainError(drain, sendErr)
		}
	}
}

// drainErrorRetryable reports whether another attempt can help: only an
// answer or a transport fault that may clear on its own, and never after the
// caller's context ended.
func drainErrorRetryable(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if statusErr, ok := errors.AsType[*drainStatusError](err); ok {
		return !statusErr.permanent()
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	if _, ok := errors.AsType[*net.OpError](err); ok {
		return true
	}
	return errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// redactDrainError removes what the drain endpoint URL and auth config could
// leak into an error that is stored, logged, or shown to an operator: the URL
// query and userinfo, and any auth value that appears in the text.
func redactDrainError(drain *domain.LogDrain, err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		if u, parseErr := url.Parse(urlErr.URL); parseErr == nil {
			msg = strings.ReplaceAll(msg, urlErr.URL, redactedEndpoint(u))
		}
	}
	msg = strings.ReplaceAll(msg, drain.EndpointURL, redactedEndpoint(parseOrEmpty(drain.EndpointURL)))
	for _, v := range drain.AuthConfig {
		if len(v) >= minRedactedSecretLen {
			msg = strings.ReplaceAll(msg, v, "[redacted]")
		}
	}
	return &redactedDrainError{msg: msg, cause: err}
}

func parseOrEmpty(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil {
		return &url.URL{}
	}
	return u
}

// redactedEndpoint is the endpoint without userinfo, query, or fragment.
func redactedEndpoint(u *url.URL) string {
	if u == nil {
		return ""
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}

// redactedDrainError carries a scrubbed message and keeps the cause for
// errors.Is and errors.As.
type redactedDrainError struct {
	msg   string
	cause error
}

func (e *redactedDrainError) Error() string { return e.msg }
func (e *redactedDrainError) Unwrap() error { return e.cause }

func (s *Service) sendOnce(ctx context.Context, drain *domain.LogDrain, payload []byte, token string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, drain.EndpointURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	switch drain.AuthType {
	case "bearer":
		if token, ok := drain.AuthConfig["token"]; ok {
			req.Header.Set("Authorization", "Bearer "+token)
		}
	case "basic":
		user := drain.AuthConfig["username"]
		pass := drain.AuthConfig["password"]
		req.SetBasicAuth(user, pass)
	case "header":
		for k, v := range drain.AuthConfig {
			if IsProtectedHeader(k) {
				continue
			}
			req.Header.Set(k, v)
		}
	}

	setVendorHeaders(req.Header, drain)

	// Set after the auth config so a drain cannot override the token.
	req.Header.Set(drainDedupeHeader, token)

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("drain request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &drainStatusError{statusCode: resp.StatusCode}
	}
	return nil
}
