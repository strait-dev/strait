package notification

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/crashpoint"
	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	statusFailed = "failed"
)

// redeliveryBaseSeconds is the wait after the first failed attempt; each later
// attempt waits four times longer.
const redeliveryBaseSeconds = 30

// Worker polls for pending notification deliveries and dispatches them.
type Worker struct {
	store   store.NotificationStore
	senders map[string]ChannelSender
	// wake holds one token while a delivery may have been committed since the
	// last claim.
	wake              chan struct{}
	deliveriesCounter metric.Int64Counter

	// interval is the poll period; zero means defaultPollInterval.
	interval time.Duration
	// claimTimeout bounds one claim; zero means notificationClaimTimeout.
	claimTimeout time.Duration
	// grace is how long a send in flight outlives the shutdown; zero means
	// shutdownGrace.
	grace time.Duration
	// loop holds the polling loop from Start until it returns. It is nil before Start.
	loop *tick.Scope
}

const (
	// defaultPollInterval is how soon a due delivery is picked up when nothing
	// wakes the worker: a retry, a lease that ended, or a lost wake.
	defaultPollInterval = 5 * time.Second
	// shutdownGrace is how long a delivery that was being sent when the shutdown
	// began has to finish and record its result. A result that cannot be recorded
	// leaves the delivery leased, and it is sent a second time when the lease ends.
	shutdownGrace = 10 * time.Second
)

const deliveryLeaseDuration time.Duration = 2 * time.Minute

const (
	// notificationWorkerConcurrent is how many deliveries one node sends at a
	// time. A claim takes no more than can start at once, so no delivery waits
	// on a lease behind another.
	notificationWorkerConcurrent = 8
	// channelConcurrent is how many of them go to one channel, so a receiver that
	// hangs leaves the other sends to the other channels.
	channelConcurrent = 2
	// notificationClaimTimeout bounds one claim. The claim locks its rows in key
	// order and waits for one another node holds, so it must not wait without end.
	notificationClaimTimeout = 30 * time.Second
)

// NewWorker creates a notification delivery worker. guard is the destination
// policy of the deployment: the webhook, Slack, and Discord channels are all
// judged by it, whatever the webhook options say. PagerDuty has one fixed address.
func NewWorker(ns store.NotificationStore, client *http.Client, guard httputil.Guard, webhookOptions ...WebhookSenderOption) *Worker {
	webhookOptions = append(slices.Clone(webhookOptions), func(w *WebhookSender) { w.destinations = guard })
	webhook := NewWebhookSender(client, webhookOptions...)
	return &Worker{
		store: ns,
		senders: map[string]ChannelSender{
			domain.ChannelTypeSlack:     NewSlackSender(client, guard),
			domain.ChannelTypeDiscord:   NewDiscordSender(client, guard),
			domain.ChannelTypeWebhook:   webhook,
			domain.ChannelTypePagerDuty: NewPagerDutySender(client, guard, webhook.retryPolicy),
		},
		wake: make(chan struct{}, 1),
	}
}

// NewWorkerWithEmail creates a notification worker and registers the email
// sender when an email client is configured.
func NewWorkerWithEmail(ns store.NotificationStore, client *http.Client, guard httputil.Guard, emailClient EmailClient, fromEmail string, webhookOptions ...WebhookSenderOption) *Worker {
	w := NewWorker(ns, client, guard, webhookOptions...)
	if emailClient == nil {
		return w
	}
	emailSender, err := NewEmailSender(emailClient, fromEmail)
	if err != nil {
		slog.Warn("failed to initialize email notification sender", "error", err)
		return w
	}
	w.RegisterSender(domain.ChannelTypeEmail, emailSender)
	return w
}

// RegisterSender adds or replaces a channel sender for the given channel type.
func (w *Worker) RegisterSender(channelType string, sender ChannelSender) {
	w.senders[channelType] = sender
}

// HasSender reports whether a sender is registered for a channel type.
func (w *Worker) HasSender(channelType string) bool {
	_, ok := w.senders[channelType]
	return ok
}

// WithDeliveriesCounter attaches an OTel counter for tracking delivery outcomes.
func (w *Worker) WithDeliveriesCounter(c metric.Int64Counter) *Worker {
	w.deliveriesCounter = c
	return w
}

// Start begins the polling loop owned by this worker. The loop exits when the
// parent context is canceled or Stop is called. Only the first call starts one.
func (w *Worker) Start(ctx context.Context) {
	if w.loop != nil {
		return
	}
	w.loop = tick.Open(ctx, 1)
	w.loop.Go("notification worker", func(ctx context.Context) (tick.None, error) {
		w.run(ctx)
		return tick.None{}, nil
	})
}

// Stop signals the polling loop to exit and waits for it, and for the sends it
// has in flight, to return. It is safe to call multiple times, and without Start.
func (w *Worker) Stop() {
	if w.loop == nil {
		return
	}
	w.loop.Cancel()
	// The grace period ends the sends, so this wait needs no end of its own.
	if err := w.loop.Close(context.Background()); err != nil {
		slog.Error("notification worker loop failed", "error", err)
	}
}

// Wake makes the worker look for due deliveries now. It never blocks.
func (w *Worker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *Worker) run(ctx context.Context) {
	// A send in flight outlives ctx by the grace period: a result that cannot be
	// recorded because the shutdown ended the context would send it twice.
	sendCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()
	grace := w.grace
	if grace <= 0 {
		grace = shutdownGrace
	}
	stopGrace := context.AfterFunc(ctx, func() { time.AfterFunc(grace, abort) })
	defer stopGrace()
	interval := w.interval
	if interval <= 0 {
		interval = defaultPollInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	sends := newSendSlots(w)
	defer sends.wait(ctx)
	// Claim once immediately on start.
	sends.fill(ctx, sendCtx)
	for {
		select {
		case <-ctx.Done():
			return
		case channelID := <-sends.finished:
			if !sends.end(channelID) {
				continue
			}
		case <-ticker.C:
		case <-w.wake:
		}
		if ctx.Err() == nil {
			sends.fill(ctx, sendCtx)
		}
	}
}

// sendSlots claims deliveries as slots free up, so one slow receiver holds its
// own slots and not the deliveries behind it. The worker's loop owns every field.
type sendSlots struct {
	worker   *Worker
	inFlight int
	// sending counts the sends in flight by channel.
	sending map[string]int
	more    bool // the last claim may have left due deliveries behind
	// finished carries the channel of each send that ended. It has room for every
	// send, so one that ends never waits for the loop.
	finished chan string
	sends    *pool.Pool
}

func newSendSlots(w *Worker) *sendSlots {
	return &sendSlots{
		worker: w, sending: map[string]int{}, finished: make(chan string, notificationWorkerConcurrent),
		sends: pool.New("notification send", pool.Policy{Workers: notificationWorkerConcurrent}),
	}
}

// end frees the slot of a send to channelID and reports whether a delivery may be
// waiting for it: one of any channel, or of this one when it had no slot left.
func (s *sendSlots) end(channelID string) bool {
	s.inFlight--
	wasFull := s.sending[channelID] >= channelConcurrent
	s.sending[channelID]--
	if s.sending[channelID] <= 0 {
		delete(s.sending, channelID)
	}
	return s.more || wasFull
}

// fill claims on claimCtx what can start now and sends it on sendCtx, which may
// outlive it. A panic ends this claim and is logged; the loop goes on, because
// one that ended would leave every notification unsent until the next restart.
func (s *sendSlots) fill(claimCtx, sendCtx context.Context) {
	free := notificationWorkerConcurrent - s.inFlight
	s.more = free <= 0
	if s.more {
		return
	}
	telemetry.RunRecovered("notification worker", func() {
		deliveries, err := s.worker.claim(claimCtx, store.NotificationRoom{
			Total: free, PerChannel: channelConcurrent, Sending: s.sending,
		})
		if err != nil {
			if claimCtx.Err() == nil {
				slog.Error("failed to claim pending notification deliveries", "error", err)
			}
			return
		}
		if len(deliveries) == 0 {
			return
		}
		crashpoint.Hit(crashpoint.NotificationAfterClaim)
		for i := range deliveries {
			s.start(sendCtx, &deliveries[i])
		}
		s.more = len(deliveries) >= free
	})
}

func (s *sendSlots) start(ctx context.Context, d *domain.NotificationDelivery) {
	s.inFlight++
	s.sending[d.ChannelID]++
	channelID := d.ChannelID
	// A claimed delivery is sent whatever happened to ctx since: the send records its result. Its panic
	// is recovered in the task, so there is no error to read.
	_ = s.sends.Go(context.WithoutCancel(ctx), func(context.Context) (tick.None, error) {
		defer func() { s.finished <- channelID }()
		telemetry.RunRecovered("notification delivery", func() {
			if err := s.worker.dispatch(ctx, d); err != nil {
				slog.Warn("notification delivery failed", "delivery_id", d.ID, "channel_id", d.ChannelID, "error", err)
			}
		})
		return tick.None{}, nil
	})
}

// wait returns when every send has ended, whatever happens to ctx.
func (s *sendSlots) wait(ctx context.Context) {
	if err := s.sends.Shutdown(context.WithoutCancel(ctx)); err != nil {
		slog.Error("notification worker: stop sends", "error", err)
	}
}

// claim leases the due deliveries that room can take. The claim waits for a row another node
// holds, so it has a deadline: a holder that never lets go ends this pass, not
// the loop.
func (w *Worker) claim(ctx context.Context, room store.NotificationRoom) ([]domain.NotificationDelivery, error) {
	timeout := w.claimTimeout
	if timeout <= 0 {
		timeout = notificationClaimTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return w.store.ClaimPendingNotificationDeliveries(ctx, room, deliveryLeaseDuration)
}

//nolint:gocognit,maintidx,nestif // one status change per delivery outcome
func (w *Worker) dispatch(ctx context.Context, d *domain.NotificationDelivery) (err error) {
	// The send is in the trace of the event it announces, which is that of the run.
	ctx = store.ContextWithTrace(ctx, d.Traceparent, "")
	ctx, span := telemetry.StartSpan(ctx, telemetry.SpanNotificationSend, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String(telemetry.SpanKeyNotificationDeliveryID, d.ID),
		attribute.String(telemetry.SpanKeyChannelID, d.ChannelID),
		attribute.String(telemetry.SpanKeyProjectID, d.ProjectID),
		attribute.Int(telemetry.SpanKeyAttempt, d.Attempts+1),
		attribute.Int(telemetry.SpanKeyMaxAttempts, d.MaxAttempts),
	))
	defer func() {
		span.SetAttributes(attribute.String(telemetry.SpanKeyStatus, d.Status))
		telemetry.FailSpan(span, err)
		span.End()
	}()

	ch, err := w.store.GetNotificationChannel(ctx, d.ChannelID, d.ProjectID)
	if err != nil {
		telemetry.FailSpan(span, err)
		d.Attempts++
		d.LastError = fmt.Sprintf("failed to get channel: %v", err)
		d.Status = statusFailed
		d.NextRetryAt = nil
		return w.finishClaim(ctx, d)
	}
	if !ch.Enabled {
		telemetry.FailSpanExpected(span, "channel_disabled")
		d.LastError = "notification channel disabled"
		d.Status = statusFailed
		d.NextRetryAt = nil
		if w.deliveriesCounter != nil {
			w.deliveriesCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("status", "disabled")))
		}
		return w.finishClaim(ctx, d)
	}

	span.SetAttributes(attribute.String(telemetry.SpanKeyChannelType, ch.ChannelType))
	sender, ok := w.senders[ch.ChannelType]
	if !ok {
		telemetry.FailSpanExpected(span, "channel_unsupported")
		d.Attempts++
		if ch.ChannelType == domain.ChannelTypeEmail {
			d.LastError = ErrEmailTransportNotConfigured.Error()
		} else {
			d.LastError = "unsupported channel type: " + ch.ChannelType
		}
		d.Status = statusFailed
		d.NextRetryAt = nil
		return w.finishClaim(ctx, d)
	}

	sendErr := sender.Send(ctx, ch, d)
	crashpoint.Hit(crashpoint.NotificationAfterSend)
	d.Attempts++

	if sendErr != nil {
		telemetry.FailSpanExpected(span, "send_failed")
		d.LastError = sanitizeDeliveryError(sendErr)
		if deadletter.Exhausted(d.Attempts, d.MaxAttempts) {
			d.Status = statusFailed
			d.NextRetryAt = nil
		} else {
			d.Status = "pending"
			// Exponential backoff: 30s, 120s, 480s, ...
			backoff := time.Duration(redeliveryBaseSeconds*math.Pow(4, float64(d.Attempts-1))) * time.Second
			next := time.Now().Add(backoff)
			d.NextRetryAt = &next
		}
		if w.deliveriesCounter != nil {
			w.deliveriesCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("status", "error")))
		}
	} else {
		d.Status = "delivered"
		d.LastError = ""
		d.NextRetryAt = nil
		now := time.Now()
		d.DeliveredAt = &now
		if w.deliveriesCounter != nil {
			w.deliveriesCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("status", "success")))
		}
	}

	return w.finishClaim(ctx, d)
}

func (w *Worker) finishClaim(ctx context.Context, d *domain.NotificationDelivery) error {
	updated, err := w.store.UpdateClaimedNotificationDelivery(ctx, d)
	if err != nil {
		return err
	}
	if !updated {
		slog.Warn("notification delivery lease lost before update", "delivery_id", d.ID, "channel_id", d.ChannelID)
	}
	return nil
}
