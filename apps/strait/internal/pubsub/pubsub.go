package pubsub

import "context"

// PubSubMessage represents a single message to be published.
type PubSubMessage struct {
	Channel string
	Data    []byte
}

type Publisher interface {
	Publish(ctx context.Context, channel string, data []byte) error
	PublishBatch(ctx context.Context, messages []PubSubMessage) error
	Subscribe(ctx context.Context, channel string) (*Subscription, error)
	Close() error
}

// Subscription delivers the messages of one channel. Ch closes when the
// subscription is closed; a closed Ch says nothing about the channel and must
// not be read as a message.
type Subscription struct {
	Ch          <-chan []byte
	reconnected <-chan struct{}
	overflowed  <-chan struct{}
	cancel      context.CancelFunc
}

// NewSubscriptionWithGaps is NewSubscription for a publisher that can report
// lost messages.
func NewSubscriptionWithGaps(
	ch <-chan []byte,
	reconnected, overflowed <-chan struct{},
	cancel context.CancelFunc,
) *Subscription {
	return &Subscription{Ch: ch, reconnected: reconnected, overflowed: overflowed, cancel: cancel}
}

// NewSubscription creates a Subscription with a channel and cancel function. It
// never reports a gap.
func NewSubscription(ch <-chan []byte, cancel context.CancelFunc) *Subscription {
	return &Subscription{Ch: ch, cancel: cancel}
}

func (s *Subscription) Close() {
	s.cancel()
}

// Reconnected receives after the connection behind the subscription was lost
// and replaced: messages published in between are gone.
func (s *Subscription) Reconnected() <-chan struct{} { return s.reconnected }

// Overflowed receives after the oldest unread messages were dropped because the
// subscriber fell behind.
func (s *Subscription) Overflowed() <-chan struct{} { return s.overflowed }
