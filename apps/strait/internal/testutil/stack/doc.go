// Package stack runs the real strait binary for tests: Postgres and Redis from the testutil containers, a database of
// its own migrated by the binary, the application role, strait processes in any mode, a fake customer endpoint, and a
// wall clock the test can move. The crash harness kills its processes; the journeys of internal/e2e/journey drive one
// process in all mode as a customer would. Everything but this file builds only with -tags integration or -tags crash.
package stack
