//go:build crash

package crash

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"time"

	"strait/internal/publicid"
)

// The delivery sinks a DeliverySinks receiver tells apart by path.
const (
	SinkWebhook      = "webhook"
	SinkNotification = "notification"
	SinkDrain        = "drain"
)

// SinkHit is one request a delivery sink received.
type SinkHit struct {
	At time.Time
	// Key names what the request carries: the delivery id of a webhook or a
	// notification, or the Idempotency-Key token of a log drain batch. A webhook
	// batch request makes one hit for each delivery it carries.
	Key string
	// ReplayKey is the key a receiver drops a repeated webhook by.
	ReplayKey string
	// Items are the ids of the run events a log drain request carried, in order.
	Items []string
	// Refused reports that the sink answered the request with an error.
	Refused bool
}

const (
	// drainRefuseEvery picks the log drain batches whose first send the sink
	// refuses: the first it sees and every tenth after it. Refusing every one
	// would make a long backlog crawl through the drain's retry delay.
	drainRefuseEvery = 10
	// drainRefusals is how many requests of such a batch the sink refuses: the
	// sender tries a 503 three times, so the first send fails as a whole.
	drainRefusals = 3
)

// DeliverySinks is one customer receiver for the three delivery paths: webhook
// subscriptions, notification channels, and log drains. It records every
// request, so a test can compare what a project delivered with what its rows say
// should have arrived. It answers 200, except to the first send of every tenth
// log drain batch. A log drain reaches it only when the processes list 127.0.0.1
// in LOG_DRAIN_ALLOWED_PRIVATE_HOSTS. It runs in the test process, so kills of
// strait processes never touch the ledger.
type DeliverySinks struct {
	server *httptest.Server

	mu   sync.Mutex
	hits map[string][]SinkHit
	// drainRefusalsLeft is how many more requests of each log drain batch the
	// sink refuses.
	drainRefusalsLeft map[string]int
}

// NewDeliverySinks starts a receiver that the stack closes with the test.
func (s *Stack) NewDeliverySinks() *DeliverySinks {
	d := &DeliverySinks{hits: make(map[string][]SinkHit), drainRefusalsLeft: make(map[string]int)}
	mux := http.NewServeMux()
	mux.HandleFunc("/"+SinkWebhook, d.serveWebhook)
	mux.HandleFunc("/"+SinkNotification, d.serveNotification)
	mux.HandleFunc("/"+SinkDrain, d.serveDrain)
	d.server = httptest.NewServer(mux)
	s.addCloser(d.server.Close)
	return d
}

// URL is the address of one sink.
func (d *DeliverySinks) URL(sink string) string { return d.server.URL + "/" + sink }

// Hits returns a copy of what a sink received, in arrival order.
func (d *DeliverySinks) Hits(sink string) []SinkHit {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.hits[sink])
}

func (d *DeliverySinks) record(sink string, hits ...SinkHit) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.hits[sink] = append(d.hits[sink], hits...)
}

// serveWebhook records a webhook request. A batch request carries a JSON array
// of deliveries; any other request carries its delivery id in a header.
func (d *DeliverySinks) serveWebhook(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	now := time.Now()
	if r.Header.Get("X-Strait-Batch") == trueValue {
		var items []struct {
			DeliveryID string `json:"delivery_id"`
		}
		if err := json.Unmarshal(body, &items); err == nil {
			hits := make([]SinkHit, 0, len(items))
			for _, it := range items {
				hits = append(hits, SinkHit{At: now, Key: publicid.UUID(it.DeliveryID)})
			}
			d.record(SinkWebhook, hits...)
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	d.record(SinkWebhook, SinkHit{
		At: now, Key: publicid.UUID(r.Header.Get("X-Strait-Delivery-Id")), ReplayKey: r.Header.Get("X-Strait-Replay-Key"),
	})
	w.WriteHeader(http.StatusOK)
}

// serveNotification records a notification request by its delivery id, which a
// channel with a secret signs into the request.
func (d *DeliverySinks) serveNotification(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	d.record(SinkNotification, SinkHit{At: time.Now(), Key: publicid.UUID(r.Header.Get("X-Strait-Delivery-Id"))})
	w.WriteHeader(http.StatusOK)
}

// serveDrain records a log drain request by its dedupe token and the ids of
// the run events in its body, and refuses the first send of every tenth batch.
func (d *DeliverySinks) serveDrain(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var events []struct {
		ID string `json:"id"`
	}
	hit := SinkHit{At: time.Now(), Key: r.Header.Get("Idempotency-Key")}
	if err := json.Unmarshal(body, &events); err == nil {
		for _, e := range events {
			hit.Items = append(hit.Items, publicid.UUID(e.ID))
		}
	}
	d.mu.Lock()
	left, seen := d.drainRefusalsLeft[hit.Key]
	if !seen && len(d.drainRefusalsLeft)%drainRefuseEvery == 0 {
		left = drainRefusals
	}
	hit.Refused = left > 0
	d.drainRefusalsLeft[hit.Key] = max(left-1, 0)
	d.hits[SinkDrain] = append(d.hits[SinkDrain], hit)
	d.mu.Unlock()
	if hit.Refused {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// DeliveryTargets are the delivery paths added to the stack's project.
type DeliveryTargets struct {
	SubscriptionID string
	ChannelID      string
}

// AddDeliveryTargets gives the stack's project a webhook subscription to
// completed runs and a notification channel that signs its requests, both
// pointing at the sinks.
func (s *Stack) AddDeliveryTargets(ctx context.Context, sinks *DeliverySinks) (DeliveryTargets, error) {
	var t DeliveryTargets
	if err := s.DB.QueryRow(ctx, `
		INSERT INTO webhook_subscriptions (project_id, webhook_url, event_types, secret)
		VALUES ($1, $2, ARRAY['run.completed'], 'whsec_crash') RETURNING id::text`,
		s.ProjectID(), sinks.URL(SinkWebhook)).Scan(&t.SubscriptionID); err != nil {
		return t, fmt.Errorf("add a webhook subscription: %w", err)
	}
	config, err := json.Marshal(map[string]string{"url": sinks.URL(SinkNotification), "secret": "notify_crash"})
	if err != nil {
		return t, fmt.Errorf("marshal the notification channel config: %w", err)
	}
	if err := s.DB.QueryRow(ctx, `
		INSERT INTO notification_channels (project_id, channel_type, name, config)
		VALUES ($1, 'webhook', 'crash', $2) RETURNING id::text`,
		s.ProjectID(), config).Scan(&t.ChannelID); err != nil {
		return t, fmt.Errorf("add a notification channel: %w", err)
	}
	return t, nil
}

// AddLogDrain gives the stack's project a log drain pointing at the drain sink
// and returns its id.
func (s *Stack) AddLogDrain(ctx context.Context, sinks *DeliverySinks) (string, error) {
	var id string
	if err := s.DB.QueryRow(ctx, `
		INSERT INTO log_drains (project_id, name, drain_type, endpoint_url)
		VALUES ($1, 'crash', 'http', $2) RETURNING id::text`,
		s.ProjectID(), sinks.URL(SinkDrain)).Scan(&id); err != nil {
		return "", fmt.Errorf("add a log drain: %w", err)
	}
	return id, nil
}
