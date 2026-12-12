package webhook

import (
	"context"
	"errors"
	"maps"
	"math/rand/v2"
	"time"

	"github.com/samber/lo"
	"github.com/sourcegraph/conc"
	"github.com/sourcegraph/conc/panics"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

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
	finished chan deliveryUnit
	requests conc.WaitGroup
	panics   panics.Catcher
}

func newDispatcher(worker *DeliveryWorker) *dispatcher {
	return &dispatcher{
		worker:   worker,
		held:     make(map[string]int),
		finished: make(chan deliveryUnit, worker.concurrency),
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
		d.worker.logger.Error("failed to claim due webhook deliveries", "error", err)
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
	d.requests.Go(func() {
		defer func() { d.finished <- unit }()
		d.panics.Try(func() { d.worker.send(ctx, unit) })
	})
}

func (d *dispatcher) release(ctx context.Context, unit deliveryUnit) {
	deliveryMetrics().inFlight.Add(ctx, -1)
	d.slots--
	d.held[unit.host]--
	if d.held[unit.host] <= 0 {
		delete(d.held, unit.host)
	}
	d.panics.Repanic()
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
	d.requests.Wait()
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
		// so they must stay on the individual delivery path. Batching is
		// safe only for unsigned legacy run/event deliveries.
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
	if unit.batch {
		// Every delivery of a batch shares (tenant, url), so the first URL is
		// the URL of the request.
		n.attemptBatchDelivery(ctx, unit.deliveries[0].WebhookURL, unit.deliveries)
		return
	}
	n.attemptDelivery(ctx, &unit.deliveries[0])
}
