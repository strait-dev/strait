package webhook

import (
	"context"
	"maps"
	"net/url"
	"strings"

	"github.com/leonardomso/tick"

	"strait/internal/domain"
)

// processBatch runs one claim of up to 100 deliveries to completion, for tests
// of what happens to a claimed delivery.
func (n *DeliveryWorker) processBatch(ctx context.Context) {
	deliveries, err := n.store.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{
		Limit:   100,
		PerHost: 100,
		Lease:   deliveryClaimLease,
	})
	if err != nil {
		n.logger.Error("failed to claim due webhook deliveries", "error", err)
		return
	}
	n.processIndividual(ctx, deliveries)
}

func (n *DeliveryWorker) processIndividual(ctx context.Context, deliveries []domain.WebhookDelivery) {
	units := n.deliveryUnits(deliveries)
	err := tick.ForEachIndex(context.WithoutCancel(ctx), tick.Limit(n.concurrency), "send", len(units), func(_ context.Context, i int) error {
		n.send(ctx, units[i])
		return nil
	})
	if err != nil {
		panic(err)
	}
}

// claimRows applies a claim's bounds to due rows, as the store's claim does.
// claimed holds the rows taken and not yet written back.
func claimRows(rows []domain.WebhookDelivery, claim domain.WebhookClaim, claimed map[string]bool) []domain.WebhookDelivery {
	held := make(map[string]int, len(claim.InFlight))
	maps.Copy(held, claim.InFlight)
	var taken []domain.WebhookDelivery
	// pass takes the oldest rows that allowed admits, up to total in all.
	pass := func(total int, allowed func(host string) bool) {
		for i := range rows {
			row := rows[i]
			if len(taken) >= total || claimed[row.ID] {
				continue
			}
			if parsed, err := url.Parse(row.WebhookURL); err == nil {
				row.EndpointHost = strings.ToLower(parsed.Host)
			}
			if !allowed(row.EndpointHost) {
				continue
			}
			held[row.EndpointHost]++
			claimed[row.ID] = true
			taken = append(taken, row)
		}
	}
	pass(claim.Limit-claim.Reserved, func(host string) bool { return held[host] < claim.PerHost })
	pass(claim.Limit, func(host string) bool { return held[host] == 0 })
	return taken
}
