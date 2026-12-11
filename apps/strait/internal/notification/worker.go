package notification

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"

	concpool "github.com/sourcegraph/conc/pool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/crashpoint"
	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

const (
	statusFailed = "failed"
)

// redeliveryBaseSeconds is the wait after the first failed attempt; each later
// attempt waits four times longer.
const redeliveryBaseSeconds = 30

// Worker polls for pending notification deliveries and dispatches them.
type Worker struct {
	store             store.NotificationStore
	senders           map[string]ChannelSender
	done              chan struct{}
	stopOnce          sync.Once
	deliveriesCounter metric.Int64Counter

	// interval is the poll period; zero means defaultPollInterval.
	interval time.Duration
	// claimTimeout bounds one claim; zero means notificationClaimTimeout.
	claimTimeout time.Duration
	// grace is how long a send in flight outlives the shutdown; zero means
	// shutdownGrace.
	grace time.Duration
	// exited is closed when the polling loop has returned. It is nil until Start.
	exited    chan struct{}
	cancelRun context.CancelFunc
}

const (
	defaultPollInterval = 30 * time.Second
	// shutdownGrace is how long a delivery that was being sent when the shutdown
	// began has to finish and record its result. A result that cannot be recorded
	// leaves the delivery leased, and it is sent a second time when the lease ends.
	shutdownGrace = 10 * time.Second
)

const deliveryLeaseDuration time.Duration = 120_000_000_000

const (
	notificationClaimBatchSize   = 16
	notificationWorkerConcurrent = 8
	// notificationClaimTimeout bounds one claim. The claim locks its rows in key
	// order and waits for one another node holds, so it must not wait without end.
	notificationClaimTimeout = 30 * time.Second
)

// NewWorker creates a notification delivery worker. guard is the destination
// policy of the deployment: the webhook, Slack, and Discord channels are all
// judged by it, whatever the webhook options say.
func NewWorker(ns store.NotificationStore, client *http.Client, guard httputil.Guard, webhookOptions ...WebhookSenderOption) *Worker {
	webhookOptions = append(slices.Clone(webhookOptions), func(w *WebhookSender) { w.guard = guard })
	return &Worker{
		store: ns,
		senders: map[string]ChannelSender{
			domain.ChannelTypeSlack:   NewSlackSender(client, guard),
			domain.ChannelTypeDiscord: NewDiscordSender(client, guard),
			domain.ChannelTypeWebhook: NewWebhookSender(client, webhookOptions...),
		},
		done: make(chan struct{}),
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
// parent context is canceled or Stop is called.
func (w *Worker) Start(ctx context.Context) {
	w.exited = make(chan struct{})
	runCtx, cancel := context.WithCancel(ctx)
	w.cancelRun = cancel
	go w.run(runCtx)
}

// Stop signals the polling loop to exit and waits for it, and for the sends it
// has in flight, to return. It is safe to call multiple times.
func (w *Worker) Stop() {
	w.stopOnce.Do(func() {
		close(w.done)
		if w.cancelRun != nil {
			w.cancelRun()
		}
	})
	if w.exited != nil {
		<-w.exited
	}
}

func (w *Worker) run(ctx context.Context) {
	defer close(w.exited)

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

	// Process once immediately on start.
	w.processSafely(ctx, sendCtx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.processSafely(ctx, sendCtx)
		}
	}
}

// processSafely runs one pass. A panic ends that pass and is logged; the loop
// goes on, because a recovered panic that ended the loop would leave every
// notification unsent until the next restart.
func (w *Worker) processSafely(ctx, sendCtx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("notification worker panic recovered", "panic", r)
		}
	}()
	w.processWith(ctx, sendCtx)
}

// process claims and sends until nothing is waiting.
func (w *Worker) process(ctx context.Context) { w.processWith(ctx, ctx) }

// processWith claims on claimCtx and sends on sendCtx, which may outlive it.
func (w *Worker) processWith(claimCtx, sendCtx context.Context) {
	for {
		deliveries, err := w.claim(claimCtx)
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
		w.dispatchBatch(sendCtx, deliveries)
	}
}

// claim leases a batch of due deliveries. The claim waits for a row another node
// holds, so it has a deadline: a holder that never lets go ends this pass, not
// the loop.
func (w *Worker) claim(ctx context.Context) ([]domain.NotificationDelivery, error) {
	timeout := w.claimTimeout
	if timeout <= 0 {
		timeout = notificationClaimTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return w.store.ClaimPendingNotificationDeliveries(ctx, notificationClaimBatchSize, deliveryLeaseDuration)
}

func (w *Worker) dispatchBatch(ctx context.Context, deliveries []domain.NotificationDelivery) {
	p := concpool.New().WithContext(ctx).WithMaxGoroutines(notificationWorkerConcurrent)
	for i := range deliveries {
		d := deliveries[i]
		p.Go(func(ctx context.Context) error {
			if err := w.dispatch(ctx, &d); err != nil {
				slog.Warn("notification delivery failed", "delivery_id", d.ID, "channel_id", d.ChannelID, "error", err)
			}
			return nil
		})
	}
	_ = p.Wait()
}

//nolint:gocognit,maintidx,nestif // one status change per delivery outcome
func (w *Worker) dispatch(ctx context.Context, d *domain.NotificationDelivery) error {
	ch, err := w.store.GetNotificationChannel(ctx, d.ChannelID, d.ProjectID)
	if err != nil {
		d.Attempts++
		d.LastError = fmt.Sprintf("failed to get channel: %v", err)
		d.Status = statusFailed
		d.NextRetryAt = nil
		return w.finishClaim(ctx, d)
	}
	if !ch.Enabled {
		d.LastError = "notification channel disabled"
		d.Status = statusFailed
		d.NextRetryAt = nil
		if w.deliveriesCounter != nil {
			w.deliveriesCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("status", "disabled")))
		}
		return w.finishClaim(ctx, d)
	}

	sender, ok := w.senders[ch.ChannelType]
	if !ok {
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
