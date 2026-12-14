package workers

import (
	"context"

	"strait/internal/pubsub"
	"strait/internal/testutil/tasks"
)

// noopPub is a non-nil pubsub.Publisher used by unit tests that need to
// satisfy NewServer's pub != nil precondition without bringing up a real
// Redis. Subscribe returns a subscription that closes when its context
// cancels; Publish is a no-op. Mirrors noopPublisher in the integration
// suite but is available without the integration build tag.
type noopPub struct{}

func (noopPub) Publish(_ context.Context, _ string, _ []byte) error { return nil }
func (noopPub) PublishBatch(_ context.Context, _ []pubsub.PubSubMessage) error {
	return nil
}

func (noopPub) Subscribe(ctx context.Context, _ string) (*pubsub.Subscription, error) {
	ch := make(chan []byte)
	ended := make(chan struct{})
	ctx2, cancel := context.WithCancel(ctx)
	context.AfterFunc(ctx2, func() {
		close(ch)
		close(ended)
	})
	return pubsub.NewSubscription(ch, func() {
		cancel()
		<-ended
	}), nil
}
func (noopPub) Close() error { return nil }
