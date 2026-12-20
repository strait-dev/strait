package rest

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var authMetrics = newAuthRuntimeMetrics(otel.Meter("strait/api_auth"))

const (
	authKindOIDC         = "oidc"
	authOutcomeThrottled = "throttled"
)

type (
	authDecisionKey struct{ kind, outcome string }
	authKindKey     struct{ kind string }
	authScopeKey    struct{ scope string }
	authResultKey   struct{ result string }
)

// The label sets are bounded enumerations, so each combination is built once
// instead of allocating a new attribute set on every authenticated request.
var (
	authDecisionOptions = buildAuthOptions(
		[]string{fieldAPIKey, fieldJWT, authKindOIDC, fieldInternalSecret, wordUnknown},
		[]string{fieldSuccess, fieldFailure, authOutcomeThrottled},
		func(kind, outcome string) metric.MeasurementOption {
			return metric.WithAttributes(
				attribute.String("kind", normalizeAuthKind(kind)),
				attribute.String("outcome", normalizeAuthOutcome(outcome)),
			)
		},
	)
	authTokenAgeOptions = buildAuthKindOptions(func(kind string) metric.MeasurementOption {
		return metric.WithAttributes(attribute.String("kind", normalizeAuthKind(kind)))
	})
	authThrottleOptions = buildAuthScopeOptions(func(scope string) metric.MeasurementOption {
		return metric.WithAttributes(attribute.String(fieldScope, normalizeAuthThrottleScope(scope)))
	})
	authKeyHintOptions = buildAuthResultOptions(func(result string) metric.MeasurementOption {
		return metric.WithAttributes(attribute.String("result", result))
	})
)

func buildAuthOptions(kinds, outcomes []string, build func(string, string) metric.MeasurementOption) map[authDecisionKey]metric.MeasurementOption {
	options := make(map[authDecisionKey]metric.MeasurementOption, len(kinds)*len(outcomes))
	for _, kind := range kinds {
		for _, outcome := range outcomes {
			options[authDecisionKey{kind, outcome}] = build(kind, outcome)
		}
	}
	return options
}

func buildAuthKindOptions(build func(string) metric.MeasurementOption) map[authKindKey]metric.MeasurementOption {
	kinds := []string{fieldAPIKey, fieldJWT, authKindOIDC, fieldInternalSecret, wordUnknown}
	options := make(map[authKindKey]metric.MeasurementOption, len(kinds))
	for _, kind := range kinds {
		options[authKindKey{kind}] = build(kind)
	}
	return options
}

func buildAuthScopeOptions(build func(string) metric.MeasurementOption) map[authScopeKey]metric.MeasurementOption {
	scopes := []string{fieldAPIKey, fieldJWT, authKindOIDC, fieldInternalSecret, fieldAuth}
	options := make(map[authScopeKey]metric.MeasurementOption, len(scopes)+1)
	for _, scope := range scopes {
		options[authScopeKey{scope}] = build(scope)
	}
	options[authScopeKey{"unknown"}] = build("unknown")
	return options
}

func buildAuthResultOptions(build func(string) metric.MeasurementOption) map[authResultKey]metric.MeasurementOption {
	results := []string{authKeyHintHit, authKeyHintMiss, authKeyHintMismatch, authKeyHintRefused}
	options := make(map[authResultKey]metric.MeasurementOption, len(results))
	for _, result := range results {
		options[authResultKey{result}] = build(result)
	}
	return options
}

func authDecisionOption(kind, outcome string) metric.MeasurementOption {
	if option, ok := authDecisionOptions[authDecisionKey{normalizeAuthKind(kind), normalizeAuthOutcome(outcome)}]; ok {
		return option
	}
	return metric.WithAttributes(
		attribute.String("kind", normalizeAuthKind(kind)),
		attribute.String("outcome", normalizeAuthOutcome(outcome)),
	)
}

type authRuntimeMetrics struct {
	decisions metric.Int64Counter
	tokenAge  metric.Float64Histogram
	throttled metric.Int64Counter
	keyHints  metric.Int64Counter
}

// Results of the guess about which project an API key belongs to, made so the
// quota can be read in the round trip that reads the key.
const (
	// authKeyHintHit: the guess named the key's project and its quota read was used.
	authKeyHintHit = "hit"
	// authKeyHintMiss: the process had not seen the key, so no quota was guessed.
	authKeyHintMiss = "miss"
	// authKeyHintMismatch: the guess named another project and its quota read was dropped.
	authKeyHintMismatch = "mismatch"
	// authKeyHintRefused: the request was refused, so its quota read was dropped.
	authKeyHintRefused = "refused"
)

func newAuthRuntimeMetrics(meter metric.Meter) authRuntimeMetrics {
	decisions, _ := meter.Int64Counter(
		"strait_auth_decisions_total",
		metric.WithDescription("Total authentication decisions by credential kind and outcome"),
		metric.WithUnit("1"),
	)
	tokenAge, _ := meter.Float64Histogram(
		"strait_auth_token_age_seconds",
		metric.WithDescription("Age of accepted authentication credentials at verification time"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(60, 300, 900, 3600, 21600, 86400, 604800, 2592000, 7776000),
	)
	throttled, _ := meter.Int64Counter(
		"strait_auth_rate_limit_throttled_total",
		metric.WithDescription("Total authentication attempts rejected by brute-force throttling"),
		metric.WithUnit("1"),
	)
	keyHints, _ := meter.Int64Counter(
		"strait_auth_key_hint_total",
		metric.WithDescription("Guesses of the project of an API key made to read its quota with the key, by result"),
		metric.WithUnit("1"),
	)
	return authRuntimeMetrics{
		decisions: decisions,
		tokenAge:  tokenAge,
		throttled: throttled,
		keyHints:  keyHints,
	}
}

func recordAuthDecision(ctx context.Context, kind, outcome string) {
	authMetrics.recordDecision(ctx, kind, outcome)
}

func recordAuthKeyHint(ctx context.Context, result string) {
	authMetrics.keyHints.Add(ctx, 1, authKeyHintOption(result))
}

func authKeyHintOption(result string) metric.MeasurementOption {
	if option, ok := authKeyHintOptions[authResultKey{result}]; ok {
		return option
	}
	return metric.WithAttributes(attribute.String("result", result))
}

func recordAuthTokenAge(ctx context.Context, kind string, issuedAt time.Time) {
	authMetrics.recordTokenAge(ctx, kind, issuedAt)
}

func recordAuthRateLimitThrottled(ctx context.Context, scope string) {
	authMetrics.recordRateLimitThrottled(ctx, scope)
}

func (m authRuntimeMetrics) recordDecision(ctx context.Context, kind, outcome string) {
	m.decisions.Add(ctx, 1, authDecisionOption(kind, outcome))
}

func (m authRuntimeMetrics) recordTokenAge(ctx context.Context, kind string, issuedAt time.Time) {
	if issuedAt.IsZero() {
		return
	}
	age := time.Since(issuedAt).Seconds()
	if age < 0 {
		age = 0
	}
	option, ok := authTokenAgeOptions[authKindKey{normalizeAuthKind(kind)}]
	if !ok {
		option = metric.WithAttributes(attribute.String("kind", normalizeAuthKind(kind)))
	}
	m.tokenAge.Record(ctx, age, option)
}

func (m authRuntimeMetrics) recordRateLimitThrottled(ctx context.Context, scope string) {
	option, ok := authThrottleOptions[authScopeKey{normalizeAuthThrottleScope(scope)}]
	if !ok {
		option = metric.WithAttributes(attribute.String(fieldScope, normalizeAuthThrottleScope(scope)))
	}
	m.throttled.Add(ctx, 1, option)
}

func normalizeAuthKind(kind string) string {
	switch kind {
	case fieldAPIKey, fieldJWT, authKindOIDC, fieldInternalSecret:
		return kind
	default:
		return wordUnknown
	}
}

func normalizeAuthOutcome(outcome string) string {
	switch outcome {
	case fieldSuccess, fieldFailure, authOutcomeThrottled:
		return outcome
	default:
		return fieldFailure
	}
}

func normalizeAuthThrottleScope(scope string) string {
	switch scope {
	case fieldAPIKey, fieldJWT, authKindOIDC, fieldInternalSecret, fieldAuth:
		return scope
	default:
		return fieldAuth
	}
}
