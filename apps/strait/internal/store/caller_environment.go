package store

import "context"

type callerEnvironmentKey struct{}

// ContextWithCallerEnvironment returns a context whose creates of caller-owned
// rows (pipelines, notification channels, webhook subscriptions, log drains,
// deployment versions, workers) and of pipeline runs without a pipeline
// environment are pinned to environmentID. The authentication of a request or
// worker stream sets it for a key bound to one environment, so that such a key
// cannot create a row that belongs to the whole project. An empty id returns ctx
// unchanged.
func ContextWithCallerEnvironment(ctx context.Context, environmentID string) context.Context {
	if environmentID == "" {
		return ctx
	}
	return context.WithValue(ctx, callerEnvironmentKey{}, environmentID)
}

// callerEnvironment is the environment ctx pins new rows to, or "" for none.
func callerEnvironment(ctx context.Context) string {
	environmentID, _ := ctx.Value(callerEnvironmentKey{}).(string)
	return environmentID
}
