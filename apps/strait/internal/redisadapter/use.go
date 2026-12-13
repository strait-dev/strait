package redisadapter

import "context"

// Policy is what a caller does when Redis does not answer. The caller carries
// it out; the adapter names it on its metrics.
type Policy string

const (
	// FailOpen continues as if Redis had no opinion.
	FailOpen Policy = "fail_open"
	// FailClosed refuses the work.
	FailClosed Policy = "fail_closed"
	// LocalFallback answers from state held by this process.
	LocalFallback Policy = "local_fallback"
	// CallerDecides is a command no Use was named for.
	CallerDecides Policy = "caller"
)

type class int

const (
	classFast class = iota
	classGuarded
	classPatient
	// classBackground has the guarded deadline and a breaker of its own, so a slow batch no
	// request waits for cannot open the breaker of the calls that deny requests.
	classBackground
	classCount
)

func (c class) String() string {
	switch c {
	case classFast:
		return "fast"
	case classPatient:
		return "patient"
	case classBackground:
		return "background"
	case classGuarded, classCount:
	}
	return "guarded"
}

// Use is one reason Strait calls Redis.
type Use struct {
	name   string
	policy Policy
	class  class
	// ungated calls are sent even when the breaker is open and do not move it.
	ungated bool
	// unpooled calls have a connection of their own, outside the pool the others wait for.
	unpooled bool
	// kept calls also have the connection that Config.Connections keeps for them.
	kept bool
	// labels are the metric labels of its calls that got no answer. Every call
	// is one during an outage, so they are built once.
	labels *unansweredLabels
}

// Policy is what the callers of this use do when Redis does not answer.
func (u Use) Policy() Policy { return u.policy }

// The uses of Redis. A command with none of them gets the guarded deadline and
// breaker.
var (
	// RateLimit is the general REST request limit.
	RateLimit = labelled(Use{name: "rate_limit", policy: LocalFallback, class: classFast})
	// SensitiveRateLimit guards audit export, audit verify and profiling.
	SensitiveRateLimit = labelled(Use{name: "sensitive_rate_limit", policy: FailClosed, class: classGuarded})
	// AuthLockout counts failed authentications. It fails open, so a shorter
	// deadline would stop enforcing it on a Redis that is only slow.
	AuthLockout = labelled(Use{name: "auth_lockout", policy: FailOpen, class: classPatient})
	// ConcurrencyLimit holds advisory concurrency slots.
	ConcurrencyLimit = labelled(Use{name: "concurrency_limit", policy: FailOpen, class: classFast})
	// ConnectionLimit leases worker and stream connections.
	ConnectionLimit = labelled(Use{name: "connection_limit", policy: FailClosed, class: classGuarded, kept: true})
	// Cache reads and fills the L2 cache and its read models.
	Cache = labelled(Use{name: "cache", policy: FailOpen, class: classFast})
	// CacheInvalidate removes or bars a cached value. Skipping one would keep
	// serving a revoked key or a removed permission, so no breaker stops it.
	CacheInvalidate = labelled(Use{name: "cache_invalidate", policy: FailOpen, class: classPatient, ungated: true})
	// CacheIndex records which cached values an invalidation must remove. It
	// is sent even with the breaker open, with the short deadline.
	CacheIndex = labelled(Use{name: "cache_index", policy: FailOpen, class: classFast, ungated: true})
	// Publish sends realtime events.
	Publish = labelled(Use{name: "publish", policy: FailOpen, class: classFast})
	// BackgroundPublish sends realtime events that no request waits for. A batch holds up to
	// 500 of them and nothing resends a lost one, so it gets longer than one command.
	BackgroundPublish = labelled(Use{name: "background_publish", policy: FailOpen, class: classBackground})
	// ControlPublish sends revocation, disconnect and invalidation signals.
	// Nothing resends a lost one, so no breaker stops it.
	ControlPublish = labelled(Use{name: "control_publish", policy: FailOpen, class: classPatient, ungated: true})
	// WebhookBreaker holds the per-endpoint webhook circuit state.
	WebhookBreaker = labelled(Use{name: "webhook_breaker", policy: FailOpen, class: classFast})
	// Subscribe opens a subscription. Its own supervisor backs off, so the
	// breaker does not delay a reconnect.
	Subscribe = labelled(Use{name: "subscribe", policy: CallerDecides, class: classGuarded, ungated: true, unpooled: true})

	unnamed = labelled(Use{name: "other", policy: CallerDecides, class: classGuarded})
)

type useKey struct{}

// With names the use of the Redis commands sent with the returned context.
func With(ctx context.Context, use Use) context.Context {
	return context.WithValue(ctx, useKey{}, use)
}

func useFrom(ctx context.Context) Use {
	if use, ok := ctx.Value(useKey{}).(Use); ok {
		return use
	}
	return unnamed
}
