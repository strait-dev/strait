package rest

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestActivityFrame(t *testing.T) {
	t.Parallel()

	t.Run("EVT-056 the frame is the whole event with the payload newlines removed", func(t *testing.T) {
		t.Parallel()
		// A crafted message with a bare newline is not valid JSON, so it orders nothing, but
		// it must not be able to end the SSE event it is framed in.
		msg := []byte("{\"id\":\"frame-a\",\"seq\":7,\"table\":\"job_runs\",\"aggregate_id\":\"run-a\"}")
		frame := activityFrames.frameFor(msg)
		crafted := activityFrames.frameFor([]byte("{\"id\":\"frame-x\"}\n\nevent: injected\r\ndata: x"))
		assert.NotContains(t, string(crafted.bytes[len(activityStreamEventPrefix):len(crafted.bytes)-len(activityStreamFrameSuffix)]), "\n")

		var want bytes.Buffer
		require.NoError(t, writeActivityStreamEvent(&want, stripSSENewlines(msg)))
		assert.Equal(t, want.Bytes(), frame.bytes)
		assert.NotContains(t, frame.bytes[len(activityStreamEventPrefix):len(frame.bytes)-len(activityStreamFrameSuffix)], []byte("\n"))
		assert.Equal(t, int64(7), frame.seq)
		assert.Equal(t, activityStreamAggregate{table: "job_runs", id: "run-a"}, frame.aggregate)
	})

	t.Run("EVT-056 a message that names no sequence orders nothing", func(t *testing.T) {
		t.Parallel()
		for _, msg := range []string{`not json`, `{"id":"frame-b"}`, `{"id":"frame-c","aggregate_id":"run-c"}`} {
			assert.Zero(t, activityFrames.frameFor([]byte(msg)).seq, msg)
		}
	})

	t.Run("equal content is prepared once and survives the publisher reusing its buffer", func(t *testing.T) {
		t.Parallel()
		cache := newActivityFrameCache()
		buffer := []byte(`{"id":"frame-d","seq":1,"table":"job_runs","aggregate_id":"run-d"}`)
		first := cache.frameFor(buffer)
		second := cache.frameFor(bytes.Clone(buffer))
		assert.Same(t, first, second)

		want := bytes.Clone(first.bytes)
		clear(buffer)
		assert.Equal(t, want, first.bytes)
	})

	t.Run("a collision serves each message its own frame", func(t *testing.T) {
		t.Parallel()
		// Two messages of different projects that land in one slot.
		cache := newActivityFrameCache()
		bySlot := map[uint64][]byte{}
		var a, b []byte
		for i := 0; b == nil; i++ {
			msg := fmt.Appendf(nil, `{"id":"collide-%d","project_id":"proj-%d","seq":%d,"table":"job_runs","aggregate_id":"run-%d"}`, i, i, i+1, i)
			slot := cache.slot(msg)
			if other, held := bySlot[slot]; held {
				a, b = other, msg
				continue
			}
			bySlot[slot] = msg
		}
		for range 3 {
			fa, fb := cache.frameFor(a), cache.frameFor(b)
			assert.Contains(t, string(fa.bytes), string(a))
			assert.Contains(t, string(fb.bytes), string(b))
			assert.NotEqual(t, fa.bytes, fb.bytes)
		}
	})

	t.Run("EVT-328 streams reading one update at once share one frame", func(t *testing.T) {
		t.Parallel()
		// Any other write to the slot replaces the frame, so the readers get a cache of their own.
		cache := newActivityFrameCache()
		msg := []byte(`{"id":"frame-e","seq":3,"table":"job_runs","aggregate_id":"run-e"}`)
		const readers = 64
		frames := make([]*activityFrame, readers)
		var wg sync.WaitGroup
		for i := range readers {
			wg.Go(func() {
				frames[i] = cache.frameFor(msg)
			})
		}
		wg.Wait()
		for _, f := range frames {
			assert.Same(t, frames[0], f)
		}
		assert.Equal(t, int64(3), frames[0].seq)
	})
}

// BenchmarkActivityStreamPerSubscriber is what one stream does to admit and frame one update that
// every stream of its project receives.
func BenchmarkActivityStreamPerSubscriber(b *testing.B) {
	msg := fmt.Appendf(nil, `{"id":"evt-1","seq":9,"topic":"run.updated","table":"job_runs","aggregate_id":"run-1","action":"update","record":{"status":"executing","pad":%q},"timestamp":"2026-01-01T00:00:00Z"}`, bytes.Repeat([]byte("x"), 300))
	var order activityStreamOrder
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		f := activityFrames.frameFor(msg)
		if !order.admitFrame(f) {
			b.Fatal("held back")
		}
		_ = f.bytes
	}
}
