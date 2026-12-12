package telemetry

import "sync/atomic"

// sentryOff is set at startup when no Sentry DSN is configured. Everything
// Sentry collects only leaves the process inside a Sentry event, so without a
// DSN nothing can read it: building and sanitizing a breadcrumb for every Redis
// command, SQL statement and run, or a hub and scope for every request, is
// wasted work. The zero value leaves Sentry on, which is what a process that
// never calls DisableSentry, and every test, expects.
var sentryOff atomic.Bool

// DisableSentry turns Sentry breadcrumbs, request hubs and request scopes into
// no-ops for the rest of the process. Call it once at startup, before the
// servers are built, when Sentry is not configured.
func DisableSentry() { sentryOff.Store(true) }

// SentryEnabled reports whether anything Sentry collects now can be sent.
// Code that builds Sentry data in a hot path checks it first.
func SentryEnabled() bool { return !sentryOff.Load() }
