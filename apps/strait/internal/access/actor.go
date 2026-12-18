package access

// Kind says which credential identified the caller.
type Kind string

const (
	// KindAPIKey is a project or organization-wide API key.
	KindAPIKey Kind = "api_key"
	// KindUser is a person: a dashboard session or a delegated OAuth token.
	KindUser Kind = "user"
	// KindMachine is an OIDC token a project's claim mapping accepted.
	KindMachine Kind = "oidc_machine"
	// KindSSEToken is a short-lived token for one event stream.
	KindSSEToken Kind = "sse_token"
	// KindRunToken is the token a run's own code reports with.
	KindRunToken Kind = "run_token"
	// KindSupport is staff of the operator with a support key. Authorize gives it
	// no permission: only the debug bundle route takes it.
	KindSupport Kind = "support_grant"
	// KindInternal is a holder of the management secret.
	KindInternal Kind = "internal"
)

// Actor is the authenticated caller of one request. It is built from verified
// credentials only; nothing the caller sends beside the credential changes who
// the actor is.
type Actor struct {
	Kind Kind
	// ID is the user id, "apikey:<id>", or "oidc:<subject>".
	ID string
	// InternalSecret is set for a caller with the internal secret. Its ID is the
	// user the caller named, who did not sign in.
	InternalSecret bool
	// ProjectID is the one project the actor acts in. It is empty for a
	// management request that names none.
	ProjectID string
	// OrgID is set for an organization-wide key: the organization whose
	// projects it may list.
	OrgID string
	// EnvironmentID binds an environment-scoped key to one environment.
	EnvironmentID string
	// Scopes is the grant of a key, stream token, run token, or machine. An
	// empty list grants nothing.
	Scopes []string
	// Ceiling limits a person's role permissions to what their token asked
	// for. Nil means the token names no limit; an empty list allows nothing.
	Ceiling []string
	// SessionID is the dashboard session of a person signed in with one.
	SessionID string
	// RoleID is the project role a session user held at sign-in check time.
	RoleID string
}
