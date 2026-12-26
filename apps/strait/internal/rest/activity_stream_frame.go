package rest

import (
	"bytes"
	"encoding/json"
	"hash/maphash"
	"sync"
	"sync/atomic"
)

const (
	// activityStreamFlushFrames and activityStreamFlushBytes bound what one
	// flush of an activity stream carries, so a stream that was behind does not
	// hold one write for long.
	activityStreamFlushFrames = 64
	activityStreamFlushBytes  = 256 << 10

	// activityFrameSlots is how many updates are kept prepared. An update is
	// needed only while the streams of its project are reading it.
	activityFrameSlots = 4096
)

// activityFrame is one live update prepared for every stream that receives it:
// the fields that order it, and the bytes to write. A node holds one stream for
// each client, so a project's update reaches all of them at once and would
// otherwise be decoded and framed once for each.
type activityFrame struct {
	msg  []byte
	once sync.Once

	// aggregate and seq are set when the update names both; seq is 0 otherwise.
	aggregate activityStreamAggregate
	seq       int64
	// bytes is the whole SSE event, with the newlines of the payload removed.
	bytes []byte
}

// activityFrameCache keeps prepared updates. It is direct mapped: a collision
// only means an update is prepared again.
type activityFrameCache struct {
	seed  maphash.Seed
	slots [activityFrameSlots]atomic.Pointer[activityFrame]
}

func newActivityFrameCache() *activityFrameCache {
	return &activityFrameCache{seed: maphash.MakeSeed()}
}

// activityFrames is shared by every stream of the process.
var activityFrames = newActivityFrameCache()

// frameFor returns the prepared form of msg. The cache is keyed by the whole
// content of the message and a hit compares every byte, so a stream gets only
// the frame of the message it was given: an update of another project can never
// be served from it.
func (c *activityFrameCache) frameFor(msg []byte) *activityFrame {
	slot := &c.slots[c.slot(msg)]
	for {
		current := slot.Load()
		if current != nil && bytes.Equal(current.msg, msg) {
			current.once.Do(current.build)
			return current
		}
		// The copy keeps the frame valid for a publisher that reuses its buffer.
		next := &activityFrame{msg: bytes.Clone(msg)}
		if slot.CompareAndSwap(current, next) {
			next.once.Do(next.build)
			return next
		}
	}
}

func (c *activityFrameCache) slot(msg []byte) uint64 {
	return maphash.Bytes(c.seed, msg) % activityFrameSlots
}

func (f *activityFrame) build() {
	var update struct {
		Table       string `json:"table"`
		AggregateID string `json:"aggregate_id"`
		Seq         int64  `json:"seq"`
	}
	if err := json.Unmarshal(f.msg, &update); err == nil && update.AggregateID != "" && update.Seq > 0 {
		f.aggregate = activityStreamAggregate{table: update.Table, id: update.AggregateID}
		f.seq = update.Seq
	}
	payload := stripSSENewlines(f.msg)
	var frame bytes.Buffer
	frame.Grow(len(activityStreamEventPrefix) + len(payload) + len(activityStreamFrameSuffix))
	// A bytes.Buffer does not fail to write.
	_ = writeActivityStreamEvent(&frame, payload)
	f.bytes = frame.Bytes()
}
