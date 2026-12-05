// Package crash is the crash harness: it runs the real strait binary against
// Postgres and Redis, kills its processes at named kill points and at random
// times, restarts them, and checks that no run is lost, stuck, or repeated
// beyond its idempotency key.
//
// Everything except this file is behind the crash build tag:
//
//	go test -tags crash ./internal/crash/...
//
// README.md documents the API the crash tests use.
package crash
