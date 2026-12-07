package clickhouse

// minRingSlots is the first allocation of a ring.
const minRingSlots = 64

// queuedRecord is a buffered record with the size it was admitted at.
type queuedRecord struct {
	record any
	size   int
}

// recordRing is the exporter's buffer: a circular queue whose owner bounds it.
// Adding and dropping at either end is O(1), so a stalled ClickHouse, which
// keeps the buffer at its cap, costs Enqueue no more than a healthy one. The
// zero value is empty and usable.
type recordRing struct {
	slots []queuedRecord
	head  int
	count int
	bytes int
}

func (r *recordRing) slot(i int) int {
	return (r.head + i) % len(r.slots)
}

// at returns the i-th record from the oldest; i must be below count.
func (r *recordRing) at(i int) queuedRecord {
	return r.slots[r.slot(i)]
}

func (r *recordRing) pushBack(q queuedRecord) {
	if r.count == len(r.slots) {
		r.grow()
	}
	r.slots[r.slot(r.count)] = q
	r.count++
	r.bytes += q.size
}

// popFront removes the oldest record; the ring must not be empty.
func (r *recordRing) popFront() queuedRecord {
	q := r.at(0)
	r.slots[r.head] = queuedRecord{}
	r.head = r.slot(1)
	r.count--
	r.bytes -= q.size
	return q
}

// popBack removes the newest record; the ring must not be empty.
func (r *recordRing) popBack() queuedRecord {
	q := r.at(r.count - 1)
	r.slots[r.slot(r.count-1)] = queuedRecord{}
	r.count--
	r.bytes -= q.size
	return q
}

func (r *recordRing) grow() {
	slots := make([]queuedRecord, max(2*len(r.slots), minRingSlots))
	for i := range r.count {
		slots[i] = r.at(i)
	}
	r.slots, r.head = slots, 0
}

// records returns the buffered records from the oldest, in a new slice.
func (r *recordRing) records() []any {
	records := make([]any, r.count)
	for i := range records {
		records[i] = r.at(i).record
	}
	return records
}
