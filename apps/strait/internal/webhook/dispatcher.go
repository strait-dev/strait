package webhook

import (
	"context"
	"errors"
	"maps"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// reservedShare sets aside one slot in this many.
const reservedShare = 5

const (
	// DefaultPollInterval is how soon a due delivery is picked up when nothing
	// wakes the worker: a retry, a redelivery, or a lost notification.
	DefaultPollInterval = 500 * time.Millisecond

	// defaultHostConcurrency is how many requests one node keeps open to one
	// endpoint host.
	defaultHostConcurrency = 10

	// deliveryClaimLease covers one attempt and the write of its outcome: a
	// claim takes only what starts at once.
	deliveryClaimLease   = 2 * time.Minute
	deliveryClaimTimeout = 10 * time.Second

	// dispatchCoalesce gathers the slots freed within a moment into one claim.
	dispatchCoalesce = 5 * time.Millisecond
	// abortGrace is how long Shutdown waits for canceled requests to return.
	abortGrace = 5 * time.Second
)

// errDeliveryAborted cancels requests still open when the drain deadline
// passes. Their attempts are not recorded: the claim expires and another node
// sends them.
var errDeliveryAborted = errors.New("webhook delivery aborted by shutdown")

// deliveryUnit is one request to send: a delivery, or several to one URL. It
// holds one slot and one place in its host's bulkhead.
type deliveryUnit struct {
	host       string
	deliveries []domain.WebhookDelivery
	batch      bool
}

// dispatcher claims due deliveries as fast as slots free up. RunWorker's
// goroutine owns all of its fields.
type dispatcher struct {
	worker   *DeliveryWorker
	slots    int
	held     map[string]int // units in flight per endpoint host
	more     bool           // the last claim may have left due deliveries behind
	finished chan finishedUnit
	requests *pool.Pool
}

// finishedUnit is a unit whose request has ended. panicked is the panic that ended it, if one did.
type finishedUnit struct {
	deliveryUnit

	panicked *tick.PanicError
}

func newDispatcher(worker *DeliveryWorker) *dispatcher {
	return &dispatcher{
		worker:   worker,
		held:     make(map[string]int),
		finished: make(chan finishedUnit, worker.concurrency),
		requests: pool.New("webhook request", pool.Policy{Workers: max(worker.concurrency, 1)}),
	}
}

// fill claims what can start now and starts it.
func (d *dispatcher) fill(ctx, sendCtx context.Context) {
	free := d.worker.concurrency - d.slots
	if free <= 0 {
		d.more = true
		return
	}
	// shared is what any host may fill. The rest of the free slots is for hosts
	// that hold none.
	shared := max(0, d.worker.concurrency-reservedSlots(d.worker.concurrency)-d.slots)

	// The claim is not canceled with the worker: a claim that commits after
	// its caller gave up would leave rows leased with nobody sending them.
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deliveryClaimTimeout)
	defer cancel()
	claimCtx, span := otel.Tracer("strait").Start(claimCtx, "webhook.Claim")
	defer span.End()

	deliveries, err := d.worker.store.ClaimDueWebhookDeliveries(claimCtx, domain.WebhookClaim{
		Limit:    free,
		Reserved: free - shared,
		PerHost:  d.worker.hostConcurrency,
		InFlight: maps.Clone(d.held),
		Lease:    deliveryClaimLease,
		Start:    walkStart(),
	})
	if err != nil {
		d.more = false
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		d.worker.logger.ErrorContext(claimCtx, "failed to claim due webhook deliveries", "error", err)
		return
	}
	span.SetAttributes(attribute.Int("claim.size", len(deliveries)))
	if len(deliveries) == 0 {
		// Rows may be held back by the reserve or a full host, and become
		// claimable when a request finishes.
		d.more = shared == 0 || d.hostSaturated()
		return
	}
	deliveryMetrics().claimSize.Record(claimCtx, int64(len(deliveries)))
	if walked := lo.CountBy(deliveries, func(delivery domain.WebhookDelivery) bool { return delivery.FromHostWalk }); walked > 0 {
		deliveryMetrics().claimedByHostWalk.Add(claimCtx, int64(walked))
		span.SetAttributes(attribute.Int("claim.walked", walked))
	}

	crashpoint.Hit(crashpoint.WebhookAfterClaim)
	d.worker.syncCircuits(claimCtx, deliveries)
	for _, unit := range d.worker.deliveryUnits(deliveries) {
		d.start(sendCtx, unit)
	}
	d.more = len(deliveries) >= shared || d.hostSaturated()
}

// reservedSlots is how many of a node's slots only hosts holding none may take,
// so that fewer hanging hosts than that can never fill the node.
func reservedSlots(concurrency int) int { return max(1, concurrency/reservedShare) }

// walkStart draws where a claim begins its walk over the hosts, from the whole
// range of their hashes.
func walkStart() int64 {
	return int64(rand.Uint64()) //nolint:gosec // A position, not a secret; the wrap to negative is intended.
}

func (d *dispatcher) start(ctx context.Context, unit deliveryUnit) {
	d.slots++
	d.held[unit.host]++
	if d.held[unit.host] == d.worker.hostConcurrency {
		deliveryMetrics().hostSaturated.Add(ctx, 1)
	}
	deliveryMetrics().inFlight.Add(ctx, 1)
	// A claimed unit is sent whatever happened to ctx since, and release reads how it ended.
	_ = d.requests.Go(context.WithoutCancel(ctx), func(context.Context) (tick.None, error) {
		done := finishedUnit{deliveryUnit: unit}
		defer func() { d.finished <- done }()
		_, err := tick.Try(ctx, "webhook request", func(ctx context.Context) (tick.None, error) {
			d.worker.send(ctx, unit)
			return tick.None{}, nil
		})
		done.panicked, _ = errors.AsType[*tick.PanicError](err)
		return tick.None{}, nil
	})
}

// release frees the slot of unit. It raises the panic of the request again: a delivery that panics
// stops the worker and is not passed over.
func (d *dispatcher) release(ctx context.Context, unit finishedUnit) {
	deliveryMetrics().inFlight.Add(ctx, -1)
	d.slots--
	d.held[unit.host]--
	if d.held[unit.host] <= 0 {
		delete(d.held, unit.host)
	}
	if unit.panicked != nil {
		panic(unit.panicked)
	}
}

func (d *dispatcher) hostSaturated() bool {
	for _, held := range d.held {
		if held >= d.worker.hostConcurrency {
			return true
		}
	}
	return false
}

// drain waits for the open requests, canceling them if the drain deadline
// passes first.
func (d *dispatcher) drain(ctx context.Context, abortSends context.CancelCauseFunc) {
	abort := d.worker.abort
	for d.slots > 0 {
		select {
		case unit := <-d.finished:
			d.release(ctx, unit)
		case <-abort:
			abortSends(errDeliveryAborted)
			abort = nil
		}
	}
}

// close ends the goroutines of the requests. They have ended or were canceled, so it does not wait long.
func (d *dispatcher) close(ctx context.Context) {
	if err := d.requests.Shutdown(context.WithoutCancel(ctx)); err != nil {
		d.worker.logger.Error("stop webhook requests", "error", err)
	}
}

// deliveryUnits splits claimed deliveries into the requests to send.
func (n *DeliveryWorker) deliveryUnits(deliveries []domain.WebhookDelivery) []deliveryUnit {
	units := make([]deliveryUnit, 0, len(deliveries))
	single := func(delivery domain.WebhookDelivery) {
		units = append(units, deliveryUnit{
			host:       delivery.EndpointHost,
			deliveries: []domain.WebhookDelivery{delivery},
		})
	}
	if !n.batchByURL {
		for i := range deliveries {
			single(deliveries[i])
		}
		return units
	}

	for _, group := range groupByURL(deliveries) {
		// Signed webhooks require per-delivery HMAC headers and replay keys,
		// so they must stay on the individual delivery path. Whether the
		// project of the others has a secret is read when the batch is sent.
		if len(group) == 1 || hasSignedDelivery(group) {
			for i := range group {
				single(group[i])
			}
			continue
		}
		for _, chunk := range chunkDeliveries(group, n.maxBatchSize) {
			units = append(units, deliveryUnit{host: chunk[0].EndpointHost, deliveries: chunk, batch: true})
		}
	}
	return units
}

func (n *DeliveryWorker) send(ctx context.Context, unit deliveryUnit) {
	if unit.batch && n.batchIsSigned(ctx, unit.deliveries) {
		n.attemptEach(ctx, unit.deliveries)
		return
	}
	if unit.batch {
		// Every delivery of a batch shares (tenant, url), so the first URL is
		// the URL of the request.
		n.attemptBatchDelivery(ctx, unit.deliveries[0].WebhookURL, unit.deliveries)
		return
	}
	n.attemptDelivery(ctx, &unit.deliveries[0])
}

// attemptEach sends deliveries to one host one by one, within the bound for a host, and returns when
// every one was tried. Their outcomes are recorded, so neither the end of ctx nor the panic of one of
// them passes over another. It raises the first panic again at the end.
func (n *DeliveryWorker) attemptEach(ctx context.Context, deliveries []domain.WebhookDelivery) {
	var panicked atomic.Pointer[tick.PanicError]
	_ = tick.ForEachIndex(context.WithoutCancel(ctx), tick.Limit(max(n.hostConcurrency, 1)), "webhook delivery", len(deliveries), func(_ context.Context, i int) error {
		_, err := tick.Try(ctx, "webhook delivery", func(ctx context.Context) (tick.None, error) {
			n.attemptDelivery(ctx, &deliveries[i])
			return tick.None{}, nil
		})
		if p, ok := errors.AsType[*tick.PanicError](err); ok {
			panicked.CompareAndSwap(nil, p)
		}
		return nil
	})
	if p := panicked.Load(); p != nil {
		panic(p)
	}
}
