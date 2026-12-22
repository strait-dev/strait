package workertask

import "context"

type slotTakenKey struct{}

// WithSlotTaken returns a context in which SlotTaken calls taken. The worker plane counts the open slots
// of the workers, and a run counts against them only once it took one; until then the caller that
// claimed the run has to count it. taken may be called more than once.
func WithSlotTaken(ctx context.Context, taken func()) context.Context {
	return context.WithValue(ctx, slotTakenKey{}, taken)
}

// SlotTaken tells whoever claimed the run of ctx that a slot of a worker is now counted as its own.
func SlotTaken(ctx context.Context) {
	if taken, ok := ctx.Value(slotTakenKey{}).(func()); ok {
		taken()
	}
}
