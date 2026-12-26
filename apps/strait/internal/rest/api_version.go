package rest

// The versions GET /health names, so a client can tell whether it speaks with this server before it sends anything
// else. They are kept here and nowhere else.
const (
	// APIVersion is the version of the HTTP API this server serves, as major.minor.patch. A client compares the
	// major version: another major is an API it does not know.
	APIVersion = "2.0.0"
	// MinCLIVersion is the oldest Strait CLI that works with this server, as major.minor.patch. An older CLI tells
	// its user to upgrade.
	MinCLIVersion = "0.2.0"
)
