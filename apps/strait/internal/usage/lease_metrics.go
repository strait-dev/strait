package usage

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// The values of the attributes of the lease metrics.
const (
	admissionLease    = "lease"
	admissionDatabase = "database"

	refillGranted     = "granted"
	refillNothingLeft = "nothing_left"
	refillBusy        = "busy"
	refillFailed      = "error"

	returnDrain   = "drain"
	returnIdle    = "idle"
	returnExpired = "expired"
	returnRevoked = "revoked"
)

type leaseInstruments struct {
	admissions metric.Int64Counter
	refills    metric.Int64Counter
	returns    metric.Int64Counter
}

var leaseMetrics = sync.OnceValue(func() leaseInstruments {
	meter := otel.Meter("strait/usage")
	var i leaseInstruments
	// An instrument that fails to register is a no-op one, so the errors need no handling.
	i.admissions, _ = meter.Int64Counter("strait_usage_lease_admissions_total",
		metric.WithDescription("Admissions on a leasing node, by whether a lease or the database decided"))
	i.refills, _ = meter.Int64Counter("strait_usage_lease_refills_total",
		metric.WithDescription("Slices a node asked for, by outcome"))
	i.returns, _ = meter.Int64Counter("strait_usage_lease_returns_total",
		metric.WithDescription("Leases given or taken back, by reason"))
	return i
})

func recordLeaseAdmission(ctx context.Context, path string) {
	leaseMetrics().admissions.Add(ctx, 1, metric.WithAttributes(attribute.String("path", path)))
}

func recordLeaseRefill(ctx context.Context, outcome string) {
	leaseMetrics().refills.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

func recordLeaseReturns(ctx context.Context, reason string, n int64) {
	if n > 0 {
		leaseMetrics().returns.Add(ctx, n, metric.WithAttributes(attribute.String("reason", reason)))
	}
}
