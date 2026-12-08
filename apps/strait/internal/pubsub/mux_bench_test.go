package pubsub

import (
	"fmt"
	"sync"
	"testing"
)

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

// BenchmarkRouteToAProjectOfSubscribers is the cost of one message for a channel with 100
// subscribers, among 100 channels, none of them reading: the connection's goroutine pays it once
// for every message that arrives, so it bounds the deliveries a node routes in a second.
func BenchmarkRouteToAProjectOfSubscribers(b *testing.B) {
	conn := &patternConn{name: "data", rings: map[string]map[*ring]struct{}{}}
	for c := range 100 {
		channel := fmt.Sprintf("events:project:proj-%03d:job_runs", c)
		for range 100 {
			conn.add(channel)
		}
	}
	data := []byte("line")
	for c := range 100 {
		for range ringSize {
			conn.route(b.Context(), fmt.Sprintf("events:project:proj-%03d:job_runs", c), data)
		}
	}
	channels := make([]string, 100)
	for c := range channels {
		channels[c] = fmt.Sprintf("events:project:proj-%03d:job_runs", c)
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		conn.route(b.Context(), channels[i%100], data)
	}
}

// BenchmarkRouteWhileSubscribersChurn is the same while streams open and close on the connection,
// which takes its lock for writing.
func BenchmarkRouteWhileSubscribersChurn(b *testing.B) {
	conn := &patternConn{name: "data", rings: map[string]map[*ring]struct{}{}}
	channels := make([]string, 100)
	for c := range channels {
		channels[c] = fmt.Sprintf("events:project:proj-%03d:job_runs", c)
		for range 100 {
			conn.add(channels[c])
		}
	}
	done := make(chan struct{})
	var churn sync.WaitGroup
	churn.Add(1)
	go func() {
		defer churn.Done()
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			conn.remove(conn.add(channels[i%100]))
		}
	}()
	data := []byte("line")
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		conn.route(b.Context(), channels[i%100], data)
	}
	close(done)
	churn.Wait()
}
