// Package runs owns how a run comes into being: every trigger source creates its
// runs through Triggerer, so the job, idempotency key and dead-letter rules are
// the same for the API, schedules, events, debounce and batch.
package runs
