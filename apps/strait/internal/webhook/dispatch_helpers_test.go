package webhook

import (
	"context"
	"net/url"
	"strings"

	"strait/internal/domain"

	concpool "github.com/sourcegraph/conc/pool"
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
	p := concpool.New().WithMaxGoroutines(n.concurrency)
	for _, unit := range n.deliveryUnits(deliveries) {
		p.Go(func() { n.send(ctx, unit) })
	}
	p.Wait()
}

// claimRows applies a claim's bounds to due rows, as the store's claim does.
// claimed holds the rows taken and not yet written back.
func claimRows(rows []domain.WebhookDelivery, claim domain.WebhookClaim, claimed map[string]bool) []domain.WebhookDelivery {
	held := make(map[string]int, len(claim.InFlight))
	for host, count := range claim.InFlight {
		held[host] = count
	}
	var taken []domain.WebhookDelivery
	for _, row := range rows {
		if len(taken) >= claim.Limit || claimed[row.ID] {
			continue
		}
		if parsed, err := url.Parse(row.WebhookURL); err == nil {
			row.EndpointHost = strings.ToLower(parsed.Host)
		}
		if held[row.EndpointHost] >= claim.PerHost {
			continue
		}
		held[row.EndpointHost]++
		claimed[row.ID] = true
		taken = append(taken, row)
	}
	return taken
}
