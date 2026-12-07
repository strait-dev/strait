package wake

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type instruments struct {
	commits       metric.Int64Counter
	notifications metric.Int64Counter
	failures      metric.Int64Counter
	// channel holds the attribute of each entry of byBit, built once.
	channel [len(byBit)]metric.MeasurementOption
}

var metrics = sync.OnceValue(func() *instruments {
	meter := otel.Meter("strait/wake")
	m := &instruments{}
	m.commits, _ = meter.Int64Counter("strait_wake_commits_total",
		metric.WithDescription("Committed transactions that asked for a wake, by channel"))
	m.notifications, _ = meter.Int64Counter("strait_wake_notifications_total",
		metric.WithDescription("Notifications sent, by channel"))
	m.failures, _ = meter.Int64Counter("strait_wake_notify_failures_total",
		metric.WithDescription("Notifications that failed, leaving the listeners to their poll"))
	for i, c := range byBit {
		m.channel[i] = metric.WithAttributeSet(attribute.NewSet(attribute.String("channel", c.name)))
	}
	return m
})

func recordCommit(set channels) {
	m := metrics()
	for i, c := range byBit {
		if set&c.bit != 0 {
			m.commits.Add(context.Background(), 1, m.channel[i])
		}
	}
}

func recordSent(ctx context.Context, set channels) {
	m := metrics()
	for i, c := range byBit {
		if set&c.bit != 0 {
			m.notifications.Add(ctx, 1, m.channel[i])
		}
	}
}

func recordFailure(ctx context.Context) { metrics().failures.Add(ctx, 1) }
