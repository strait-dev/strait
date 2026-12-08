package pubsub

import "testing"

// BenchmarkRouteToAFullRing is the cost of a message for a subscriber that is
// not reading: the oldest message is dropped and counted.
func BenchmarkRouteToAFullRing(b *testing.B) {
	conn := &patternConn{name: "data", rings: map[string]map[*ring]struct{}{}}
	conn.add("run:bench")
	data := []byte("line")
	for range ringSize {
		conn.route(b.Context(), "run:bench", data)
	}
	b.ReportAllocs()
	for b.Loop() {
		conn.route(b.Context(), "run:bench", data)
	}
}
