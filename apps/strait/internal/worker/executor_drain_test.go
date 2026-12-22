package worker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDrainController_RequestNeedsABacklog(t *testing.T) {
	t.Parallel()

	d := newDrainController(nil)
	d.observe(claimMore{})
	d.slotFreed(context.Background())
	select {
	case <-d.wakeChan():
		t.Fatal("a claim that was not full should not request a drain")
	default:
	}
	require.False(t, d.hasBacklogHint())

	d.observe(claimMore{backlog: true})
	d.slotFreed(context.Background())
	select {
	case <-d.wakeChan():
	default:
		t.Fatal("a full claim should request a drain")
	}
	require.True(t, d.hasBacklogHint())

	d.clear()
	require.False(t, d.hasBacklogHint())
}

func TestDrainController_CoalescesPendingWake(t *testing.T) {
	t.Parallel()

	d := newDrainController(nil)
	d.observe(claimMore{backlog: true})
	d.request(context.Background())
	d.request(context.Background())

	select {
	case <-d.wakeChan():
	default:
		t.Fatal("first drain wake was not delivered")
	}

	select {
	case <-d.wakeChan():
		t.Fatal("second drain wake should be coalesced")
	default:
	}
}

// Free slots of this process say nothing about the slots of the workers, so a claim that filled those
// counts only the runs that ended since.
func TestDrainController_Room(t *testing.T) {
	t.Parallel()

	d := newDrainController(nil)
	d.observe(claimMore{backlog: true})
	d.slotFreed(context.Background())
	d.slotFreed(context.Background())
	assert.Equal(t, 2, d.room(90))
	d.claiming()
	assert.Equal(t, 0, d.room(90), "a claim sees the slots that opened before it")
	d.observe(claimMore{backlog: true, refill: true})
	assert.Equal(t, 90, d.room(90))
}

func TestDrainRoom(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 25, drainRoom(100, 50))
	assert.Equal(t, 25, drainRoom(500, 0), "no more than one claim is worth waiting for")
	assert.Equal(t, 2, drainRoom(8, 2))
	assert.Equal(t, 5, drainRoom(100, 5), "never more than a claim may take")
	assert.Equal(t, 1, drainRoom(1, 50), "a single slot never waits")
}
