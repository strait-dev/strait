package rest

import (
	"runtime"
	"sync"
	"weak"
)

// mockKeyed holds one value per APIStoreMock without keeping the mock alive. A
// plain map keyed by the mock pointer would hold every mock a test run ever
// built, with the servers, request contexts and closures it references, until
// the test binary exits. An entry goes when its mock is collected, so a value
// must not itself hold the mock for the entry to go.
type mockKeyed[V any] struct {
	mu      sync.Mutex
	entries map[weak.Pointer[APIStoreMock]]V
}

func (k *mockKeyed[V]) get(mock *APIStoreMock) (V, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.entries[weak.Make(mock)]
	return v, ok
}

func (k *mockKeyed[V]) set(mock *APIStoreMock, v V) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.setLocked(mock, v)
}

// getOrCreate returns the value of mock, making it with create the first time.
func (k *mockKeyed[V]) getOrCreate(mock *APIStoreMock, create func() V) V {
	k.mu.Lock()
	defer k.mu.Unlock()
	if v, ok := k.entries[weak.Make(mock)]; ok {
		return v
	}
	v := create()
	k.setLocked(mock, v)
	return v
}

func (k *mockKeyed[V]) remove(mock *APIStoreMock) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.entries, weak.Make(mock))
}

func (k *mockKeyed[V]) setLocked(mock *APIStoreMock, v V) {
	key := weak.Make(mock)
	if k.entries == nil {
		k.entries = make(map[weak.Pointer[APIStoreMock]]V)
	}
	if _, ok := k.entries[key]; !ok {
		runtime.AddCleanup(mock, func(key weak.Pointer[APIStoreMock]) {
			k.mu.Lock()
			defer k.mu.Unlock()
			delete(k.entries, key)
		}, key)
	}
	k.entries[key] = v
}
