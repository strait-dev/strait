// Package triggers turns an event into what it does: the runs its event triggers start and the waits it wakes.
package triggers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// DedupeWindow is how long a dedupe key names one event.
	DedupeWindow = 24 * time.Hour
	// MaxDedupeKeyLength is the longest dedupe key.
	MaxDedupeKeyLength = 256
	// MaxEventKeyLength is the longest key, key prefix and cursor.
	MaxEventKeyLength = 512

	// TargetWait is the target type of the outcome that says what an event did for the waits on its key.
	TargetWait = "wait"

	// pageKeyPrefix starts the dedupe key of a page after the first one of a send by prefix.
	pageKeyPrefix = "page:"
	// signatureKeyPrefix starts the dedupe key of a signed event that has none of its own.
	signatureKeyPrefix = "signature:"
	// reasonMoreKeys is the reason of the wait outcome of a page that left keys. Its target is the last key reached.
	reasonMoreKeys = "more_keys"
)

// Store is what a send reads and writes. Every write of one send is in one transaction.
type Store interface {
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
	GetEventSourceByNameScoped(ctx context.Context, scope store.ProjectScope, name string) (*domain.EventSource, error)
	ListEventSubscriptionsBySource(ctx context.Context, scope store.TenantScope, sourceID string) ([]domain.EventSubscription, error)
	ClaimEventSignature(ctx context.Context, scope store.ProjectScope, key string, ttl time.Duration) error
	DeleteIdempotencyKey(ctx context.Context, scope store.ProjectScope, key string) (int64, error)
	// AcceptEvent takes an event without a source too: its dedupe key is then one of the project's own events.
	AcceptEvent(ctx context.Context, scope store.ProjectScope, event *domain.InboundEvent, window time.Duration) (duplicate bool, err error)
	SetEventOutcomes(ctx context.Context, scope store.ProjectScope, eventID string, outcomes []domain.InboundEventOutcome) error
	SendKeyEvent(ctx context.Context, scope store.ProjectScope, event *domain.KeyEvent) error
	AddressEvent(ctx context.Context, scope store.ProjectScope, event *domain.KeyEvent) error
	SendPrefixEvents(ctx context.Context, scope store.ProjectScope, prefix, after string, event *domain.KeyEvent) (store.PrefixSend, error)
}

var _ Store = (*store.Queries)(nil)

// Config is what a Service needs. Store, Match, Signatures and Starters are required.
type Config struct {
	Store Store
	// Match decides whether the filter of an event trigger selects a payload (eventfilter.Eval).
	Match func(filter, payload json.RawMessage) (bool, error)
	// Signatures checks the signature of a source that has one.
	Signatures Signatures
	// Starters start the target of an event trigger, by its target type: job, pipeline, workflow.
	Starters map[string]Starter
	// AcceptsRuns says whether the project takes new runs. Nil means it does.
	AcceptsRuns func(ctx context.Context, scope store.ProjectScope) (bool, error)
	// Admit holds the limit of stored events of the project, in tx. Its error refuses the send and comes back as
	// it is. Nil means no limit.
	Admit func(ctx context.Context, tx store.DBTX, projectID string) error
}

// Service sends events.
type Service struct{ cfg Config }

// NewService returns a Service.
func NewService(cfg Config) (*Service, error) {
	if cfg.Store == nil || cfg.Match == nil || cfg.Signatures.Decrypt == nil || cfg.Signatures.Validate == nil || len(cfg.Starters) == 0 {
		return nil, errors.New("triggers need a store, a filter match, signatures and starters")
	}
	return &Service{cfg: cfg}, nil
}

// SendRequest is one event. It has a source, a key or a key prefix, or a source with one of the two.
type SendRequest struct {
	// Source names an event source, whose enabled event triggers start runs.
	Source string
	// Key wakes the waits on it, open now or opened later by a run that exists now.
	Key string
	// KeyPrefix wakes the waits open now on every key that starts with it, a page of keys at a time. After is the
	// Next of the page before; only the first page may have a source.
	KeyPrefix string
	After     string
	Payload   json.RawMessage
	// DedupeKey names the event for DedupeWindow, for every sender of the project. A repeat does only what failed and
	// what no sender before it reached.
	DedupeKey string
	// Header returns a header of the request, for the signature of the source.
	Header func(name string) string
	Sender Sender
}

// Sender is who sends.
type Sender struct {
	// Identity is stored with the event, for the wait it ends.
	Identity string
	// EnvironmentID is the one environment the sender is bound to, empty for none: the event then wakes waits of
	// that environment only.
	EnvironmentID string
	// Reaches says whether a target is inside the sender's environment. Nil means every one is. It is required with
	// an EnvironmentID. It is no permission check: who made an event trigger had to hold the trigger permission of
	// its target.
	Reaches func(ctx context.Context, targetType, targetID string) (bool, error)
}

// Wakes says what a send did for waits. They are woken after the commit, by the timer leader.
type Wakes struct {
	// Sent counts the keys this call stored an event for.
	Sent int64
	// More says keys with the prefix are left: send again with After set to Next.
	More bool
	Next string
}

// SendResult is what an event did.
type SendResult struct {
	// EventID is the stored event, empty for a page of a key prefix with neither source nor dedupe key, which
	// stores only the events of its keys.
	EventID string
	// SourceID is the event source of the event, empty without one.
	SourceID string
	// Duplicate means an earlier send with this dedupe key stored the event.
	Duplicate bool
	// Started counts the runs this call started.
	Started int
	// Outcomes says what each event trigger and the waits did, over every send of this event. What is outside the
	// sender's environment is left out.
	Outcomes []domain.InboundEventOutcome
	Wakes    Wakes
	// Failed counts the targets that failed now. The event and the other targets are stored all the same.
	Failed int
	// Retry asks the sender to send the same again for the targets that failed. It is false when the event has
	// nothing that names it, because a repeat would then be a new event.
	Retry bool
	// Unreached counts the event triggers of the source that this sender does not reach and that still wait for a sender
	// that does. The waits outside the sender's environment are not counted, because it may not know of them.
	Unreached int
	// Refused lists the event triggers that matched outside the sender's environment, for the audit log only.
	Refused []RefusedTarget
}

// RefusedTarget is an event trigger that did not start for this sender.
type RefusedTarget struct{ EventTriggerID, TargetType, TargetID string }

// Send stores one event, starts the runs of the matching event triggers of its source and addresses it to the waits on
// its key, all in one transaction: the one of ctx when it has one, which the caller then commits, else its own. So a
// send that does not commit did nothing, and one that did loses no run and no wake.
//
// Errors: *InvalidError, ErrSourceNotFound, ErrSourceDisabled, ErrSignatureMissing, ErrSignatureInvalid,
// ErrSignatureReplayed, ErrSignatureMisconfigured, ErrInFlight, what Config.Admit returns, and store errors, after which
// the same may be sent again.
func (s *Service) Send(ctx context.Context, scope store.ProjectScope, req *SendRequest) (*SendResult, error) {
	if err := checkSend(req); err != nil {
		return nil, err
	}
	d := &delivery{
		req: req, scope: scope, window: DedupeWindow,
		event: &domain.InboundEvent{
			ID: domain.NewIDString(), ProjectID: scope.ProjectID(), DedupeKey: dedupeKey(req), Payload: req.Payload,
		},
	}
	if err := s.loadSource(ctx, d); err != nil {
		return nil, err
	}
	err := s.inSavepoint(ctx, func(ctx context.Context, tx store.DBTX) error {
		if s.cfg.Admit != nil {
			if err := s.cfg.Admit(ctx, tx, scope.ProjectID()); err != nil {
				return err
			}
		}
		if d.source == nil && d.event.DedupeKey == "" {
			return s.sendToWaits(ctx, d)
		}
		return s.deliver(ctx, tx, d)
	})
	if errors.Is(err, store.ErrInboundEventInFlight) {
		return nil, ErrInFlight
	}
	if err != nil {
		return nil, err
	}
	return s.result(ctx, d)
}

// loadSource reads the source of the event and checks its signature, before anything is written.
func (s *Service) loadSource(ctx context.Context, d *delivery) error {
	if d.req.Source == "" {
		return nil
	}
	source, err := s.cfg.Store.GetEventSourceByNameScoped(ctx, d.scope, d.req.Source)
	if errors.Is(err, store.ErrEventSourceNotFound) {
		return ErrSourceNotFound
	}
	if err != nil {
		return fmt.Errorf("read event source: %w", err)
	}
	if !source.Enabled {
		return ErrSourceDisabled
	}
	d.source, d.event.SourceID = source, source.ID
	if d.replayKey, err = s.cfg.Signatures.verify(source, d.req.Payload, d.req.Header); err != nil {
		return err
	}
	// A signed event without a dedupe key is named by its signature, so a repeat after a failure is the same event.
	if d.event.DedupeKey == "" && d.replayKey != "" {
		d.event.DedupeKey, d.window = signatureKeyPrefix+d.replayKey, replayWindow(source.SignatureAlgorithm)
	}
	return nil
}

// sendToWaits sends an event that nothing names and no source takes: only waits get it.
func (s *Service) sendToWaits(ctx context.Context, d *delivery) error {
	if d.req.KeyPrefix != "" {
		d.event.ID = ""
		return s.sendPage(ctx, d, d.keyEvent(nil))
	}
	// The event is stored under the id that the answer gives.
	event := d.keyEvent(nil)
	event.ID = d.event.ID
	if err := s.cfg.Store.SendKeyEvent(ctx, d.scope, event); err != nil {
		return err
	}
	d.wakes.Sent = 1
	d.record(domain.InboundEventOutcome{TargetType: TargetWait, Result: domain.InboundEventSent})
	return nil
}

func (s *Service) sendPage(ctx context.Context, d *delivery, event *domain.KeyEvent) error {
	page, err := s.cfg.Store.SendPrefixEvents(ctx, d.scope, d.req.KeyPrefix, d.req.After, event)
	if err != nil {
		return err
	}
	d.wakes = Wakes{Sent: page.Sent, More: page.More, Next: page.Next}
	return nil
}

// inSavepoint runs fn so that what it wrote is undone when it fails, inside the transaction of ctx when there is one.
func (s *Service) inSavepoint(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	if tx, ok := store.TxFromContext(ctx); ok {
		return store.WithSavepoint(ctx, tx, fn)
	}
	return s.cfg.Store.WithTx(ctx, fn)
}

func (s *Service) result(ctx context.Context, d *delivery) (*SendResult, error) {
	out := &SendResult{
		EventID: d.event.ID, SourceID: d.event.SourceID, Duplicate: d.duplicate, Started: d.started, Wakes: d.wakes,
		Failed: d.failed, Retry: d.failed > 0 && d.event.DedupeKey != "", Unreached: d.unreached, Refused: d.refused,
	}
	for i := range d.outcomes {
		if d.outcomes[i].TargetType == TargetWait {
			continue
		}
		reached, err := d.req.Sender.reaches(ctx, d.outcomes[i].TargetType, d.outcomes[i].TargetID)
		// The event is stored, so a check that fails hides the outcome and does not fail the send.
		if err != nil {
			slog.Warn("event send: environment of a target not checked", "event_id", d.event.ID, "error", err)
		}
		if err == nil && reached {
			out.Outcomes = append(out.Outcomes, d.outcomes[i])
		}
	}
	if outcome := d.waitOutcome(); outcome != nil {
		out.Outcomes = append(out.Outcomes, *outcome)
	}
	return out, nil
}

func (s Sender) reaches(ctx context.Context, targetType, targetID string) (bool, error) {
	if s.EnvironmentID == "" {
		return true, nil
	}
	return s.Reaches(ctx, targetType, targetID)
}

// dedupeKey is the key the event of req is stored under. Each page of a send by prefix is an event of its own, so the
// key of a later page has the prefix and the cursor in it (specs/prefix-send).
func dedupeKey(req *SendRequest) string {
	if req.DedupeKey == "" || req.After == "" {
		return req.DedupeKey
	}
	h := sha256.New()
	for _, part := range []string{req.DedupeKey, req.KeyPrefix, req.After} {
		fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	return pageKeyPrefix + hex.EncodeToString(h.Sum(nil))
}
