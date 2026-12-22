package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWorkerQueueAvailability_RoomAndTake(t *testing.T) {
	t.Parallel()
	anywhere := WorkerQueueRef{ProjectID: "p", QueueName: "q"}
	staging := WorkerQueueRef{ProjectID: "p", QueueName: "q", EnvironmentID: "staging"}
	other := WorkerQueueRef{ProjectID: "p", QueueName: "other"}
	slots := WorkerQueueAvailability{SlotsAvailable: 5, Free: map[WorkerQueueRef]int{anywhere: 2, staging: 1, other: 5}}

	assert.Equal(t, 3, slots.Room(staging), "the workers of the environment and those of every one")
	assert.Equal(t, 2, slots.Room(anywhere))
	assert.Equal(t, 5, slots.Room(other))
	assert.Zero(t, slots.Room(WorkerQueueRef{ProjectID: "p", QueueName: "none"}))

	slots.Take(staging, 2)
	assert.Equal(t, 1, slots.Room(staging))
	assert.Equal(t, 1, slots.Room(anywhere), "one of the two came from the shared workers")
	assert.Equal(t, 3, slots.Room(other), "never more than all workers have left")

	slots.Take(staging, 9)
	assert.Zero(t, slots.Room(other))

	total := WorkerQueueAvailability{SlotsAvailable: 4}
	total.Take(other, 1)
	assert.Equal(t, 3, total.Room(staging), "with only a total known, that is the room of each queue")
}
