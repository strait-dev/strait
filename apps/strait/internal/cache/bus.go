package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"strait/internal/domain"
	"strait/internal/pubsub"
)

const DefaultBusChannel = "strait:cachebus:v1"

type BusAction string

const (
	BusActionInvalidate BusAction = "invalidate"
	BusActionUpdate     BusAction = "update"
)

type BusMessage struct {
	Action    BusAction       `json:"action"`
	Namespace string          `json:"namespace"`
	Key       string          `json:"key"`
	Version   int64           `json:"version,omitempty"`
	Origin    string          `json:"origin"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	SentAt    time.Time       `json:"sent_at"`
}

type BusConfig struct {
	Channel string
	Origin  string
	Logger  *slog.Logger
}

type Bus struct {
	publisher pubsub.Publisher
	channel   string
	origin    string
	logger    *slog.Logger
}

func NewBus(publisher pubsub.Publisher, cfg BusConfig) *Bus {
	channel := cfg.Channel
	if channel == "" {
		channel = DefaultBusChannel
	}
	origin := cfg.Origin
	if origin == "" {
		origin = newOriginID()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Bus{
		publisher: publisher,
		channel:   channel,
		origin:    origin,
		logger:    logger,
	}
}

func (b *Bus) Origin() string {
	if b == nil {
		return ""
	}
	return b.origin
}

func (b *Bus) Channel() string {
	if b == nil {
		return DefaultBusChannel
	}
	return b.channel
}

func (b *Bus) PublishInvalidate(ctx context.Context, namespace, key string, version int64) error {
	return b.publish(ctx, BusMessage{
		Action:    BusActionInvalidate,
		Namespace: namespace,
		Key:       key,
		Version:   version,
	})
}

// PublishInvalidations publishes the entries in their order, in one round trip.
func (b *Bus) PublishInvalidations(ctx context.Context, stale []domain.CacheInvalidation) error {
	if !b.canPublish() || len(stale) == 0 {
		return nil
	}
	sentAt := time.Now().UTC()
	messages := make([]pubsub.PubSubMessage, 0, len(stale))
	for _, entry := range stale {
		data, err := marshalBusMessage(BusMessage{
			Action:    BusActionInvalidate,
			Namespace: entry.Namespace,
			Key:       entry.Key,
			Version:   entry.Version,
			Origin:    b.origin,
			SentAt:    sentAt,
		})
		if err != nil {
			return fmt.Errorf("marshal cachebus message: %w", err)
		}
		messages = append(messages, pubsub.PubSubMessage{Channel: b.channel, Data: data})
	}
	if err := b.publisher.PublishBatch(ctx, messages); err != nil {
		b.logger.Warn("cachebus publish failed; continuing without cross-replica fast invalidation",
			"channel", b.channel,
			"action", BusActionInvalidate,
			"count", len(stale),
			"error", err,
		)
		for _, entry := range stale {
			recordCacheFailOpen(ctx, entry.Namespace, "cachebus_publish")
		}
		return fmt.Errorf("publish cachebus invalidations: %w", err)
	}
	for _, entry := range stale {
		recordCacheBusEvent(ctx, string(BusActionInvalidate), entry.Namespace, "publish", sentAt)
	}
	return nil
}

func (b *Bus) PublishUpdate(ctx context.Context, namespace, key string, version int64, payload json.RawMessage) error {
	return b.publish(ctx, BusMessage{
		Action:    BusActionUpdate,
		Namespace: namespace,
		Key:       key,
		Version:   version,
		Payload:   payload,
	})
}

// Run applies the invalidations of other nodes until ctx ends. It subscribes
// again whenever it has no subscription, and drops the local caches each time
// messages may have been lost.
//
//nolint:gocognit,gocyclo,cyclop // subscribe, backoff and flush stay on one reconnect path
func (b *Bus) Run(ctx context.Context, registry *Registry) error {
	if !b.canSubscribe(registry) {
		<-ctx.Done()
		return nil
	}
	delay := busRetryFloor
	failing := false
	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()
	for ctx.Err() == nil {
		sub, err := b.publisher.Subscribe(ctx, b.channel)
		switch {
		case err != nil || sub == nil:
			// Once per outage, not once per attempt.
			if !failing && ctx.Err() == nil {
				b.logger.WarnContext(ctx, "cachebus subscribe failed; local caches rely on their TTL until it succeeds",
					"channel", b.channel,
					"error", err,
				)
			}
			failing = true
		default:
			if failing {
				b.logger.InfoContext(ctx, "cachebus subscribed again", "channel", b.channel)
				failing = false
			}
			// Nothing published while there was no subscription will arrive.
			flushAfterGap(ctx, registry, "subscribed")
			started := time.Now()
			b.consume(ctx, sub, registry)
			sub.Close()
			if time.Since(started) > busRetryCeiling {
				delay = busRetryFloor
			}
		}
		timer.Reset(delay)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		delay = min(2*delay, busRetryCeiling)
	}
	return nil
}

// maxVersionDigits is the longest decimal form of a message version.
const maxVersionDigits = 20

func marshalBusMessage(msg BusMessage) ([]byte, error) {
	if len(msg.Payload) > 0 && !json.Valid(msg.Payload) {
		return nil, errors.New("invalid cachebus payload")
	}

	size := len(`{"action":"","namespace":"","key":"","origin":"","sent_at":""}`) +
		len(msg.Action) + len(msg.Namespace) + len(msg.Key) + len(msg.Origin) + len(time.RFC3339Nano) +
		jsonStringExtraBytes(string(msg.Action)) + jsonStringExtraBytes(msg.Namespace) +
		jsonStringExtraBytes(msg.Key) + jsonStringExtraBytes(msg.Origin)
	if msg.Version != 0 {
		size += len(`,"version":`) + maxVersionDigits
	}
	if len(msg.Payload) > 0 {
		size += len(`,"payload":`) + len(msg.Payload)
	}
	out := make([]byte, 0, size)
	out = append(out, `{"action":`...)
	out = appendBusJSONString(out, string(msg.Action))
	out = append(out, `,"namespace":`...)
	out = appendBusJSONString(out, msg.Namespace)
	out = append(out, `,"key":`...)
	out = appendBusJSONString(out, msg.Key)
	if msg.Version != 0 {
		out = append(out, `,"version":`...)
		out = strconv.AppendInt(out, msg.Version, 10)
	}
	out = append(out, `,"origin":`...)
	out = appendBusJSONString(out, msg.Origin)
	if len(msg.Payload) > 0 {
		out = append(out, `,"payload":`...)
		out = append(out, msg.Payload...)
	}
	out = append(out, `,"sent_at":"`...)
	out = msg.SentAt.AppendFormat(out, time.RFC3339Nano)
	out = append(out, `"}`...)
	return out, nil
}

func jsonStringExtraBytes(value string) int {
	extra := 0
	for i := range len(value) {
		c := value[i]
		if c < ' ' {
			extra += len(`\u00xx`) - 1
			continue
		}
		if c == '"' || c == '\\' {
			extra++
		}
	}
	return extra
}

//nolint:gocognit // one escape per character class
func appendBusJSONString(out []byte, value string) []byte {
	const hex = "0123456789abcdef"

	out = append(out, '"')
	start := 0
	for i := range len(value) {
		c := value[i]
		if c == '"' || c == '\\' {
			out = append(out, value[start:i]...)
			out = append(out, '\\', c)
			start = i + 1
			continue
		}
		if c == '\b' {
			out = append(out, value[start:i]...)
			out = append(out, `\b`...)
			start = i + 1
			continue
		}
		if c == '\f' {
			out = append(out, value[start:i]...)
			out = append(out, `\f`...)
			start = i + 1
			continue
		}
		if c == '\n' {
			out = append(out, value[start:i]...)
			out = append(out, `\n`...)
			start = i + 1
			continue
		}
		if c == '\r' {
			out = append(out, value[start:i]...)
			out = append(out, `\r`...)
			start = i + 1
			continue
		}
		if c == '\t' {
			out = append(out, value[start:i]...)
			out = append(out, `\t`...)
			start = i + 1
			continue
		}
		if c < ' ' {
			out = append(out, value[start:i]...)
			out = append(out, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
			start = i + 1
		}
	}
	out = append(out, value[start:]...)
	out = append(out, '"')
	return out
}

const (
	busRetryFloor   = 100 * time.Millisecond
	busRetryCeiling = 5 * time.Second
)

func (b *Bus) publish(ctx context.Context, msg BusMessage) error {
	if !b.canPublish() {
		return nil
	}
	msg.Origin = b.origin
	msg.SentAt = time.Now().UTC()
	data, err := marshalBusMessage(msg)
	if err != nil {
		return fmt.Errorf("marshal cachebus message: %w", err)
	}
	if err := b.publisher.Publish(ctx, b.channel, data); err != nil {
		b.logger.Warn("cachebus publish failed; continuing without cross-replica fast invalidation",
			"channel", b.channel,
			"namespace", msg.Namespace,
			"action", msg.Action,
			"error", err,
		)
		recordCacheFailOpen(ctx, msg.Namespace, "cachebus_publish")
		return fmt.Errorf("publish cachebus %s: %w", msg.Action, err)
	}
	recordCacheBusEvent(ctx, string(msg.Action), msg.Namespace, "publish", msg.SentAt)
	return nil
}

// consume applies messages until ctx ends or the subscription closes.
func (b *Bus) consume(ctx context.Context, sub *pubsub.Subscription, registry *Registry) {
	for {
		var gap string
		select {
		case <-ctx.Done():
			return
		case <-sub.Reconnected():
			gap = "reconnected"
		case <-sub.Overflowed():
			gap = "overflowed"
		case data, ok := <-sub.Ch:
			if !ok {
				return
			}
			applyBusMessage(ctx, registry, data)
			continue
		}
		// Apply what was already queued first: an update from before the gap
		// applied after the flush could restore a value the gap invalidated.
		for range len(sub.Ch) {
			if data, ok := <-sub.Ch; ok {
				applyBusMessage(ctx, registry, data)
			}
		}
		flushAfterGap(ctx, registry, gap)
	}
}

func applyBusMessage(ctx context.Context, registry *Registry, data []byte) {
	var msg BusMessage
	if err := json.Unmarshal(data, &msg); err == nil {
		recordCacheBusEvent(ctx, string(msg.Action), msg.Namespace, "receive", msg.SentAt)
	}
	registry.Handle(ctx, data)
}

func flushAfterGap(ctx context.Context, registry *Registry, reason string) {
	registry.FlushLocal()
	recordCacheBusFlush(ctx, reason)
}

func (b *Bus) canPublish() bool {
	if b == nil {
		return false
	}
	return b.publisher != nil
}

func (b *Bus) canSubscribe(registry *Registry) bool {
	if !b.canPublish() {
		return false
	}
	return registry != nil
}
