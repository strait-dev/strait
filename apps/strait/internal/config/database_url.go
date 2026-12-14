package config

import (
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"strait/internal/domain"
)

func validateDatabaseConfig(cfg *Config) error {
	for _, database := range []struct{ field, url string }{
		{field: databaseURLVar, url: cfg.DatabaseURL},
		{field: "DATABASE_DIRECT_URL", url: cfg.DatabaseDirectURL},
		{field: "DATABASE_PLATFORM_URL", url: cfg.DatabasePlatformURL},
		{field: "DATABASE_PURGE_URL", url: cfg.DatabasePurgeURL},
	} {
		if database.url == "" && database.field != databaseURLVar {
			continue
		}
		err := ValidateDatabaseSSLMode(database.field, database.url, cfg.DeploymentEnvironment, cfg.DatabaseAllowInsecureLocal)
		if err != nil {
			return err
		}
	}
	return nil
}

// secureSSLModes are the libpq sslmode values that never use an unencrypted
// connection. The rest either allow one or fall back to it, as "prefer", the
// default when sslmode is unset, does.
var secureSSLModes = map[string]bool{
	"require":     true,
	"verify-ca":   true,
	"verify-full": true,
}

// databaseSSLMode extracts the (lowercased) sslmode from a postgres URL or a
// keyword/value DSN. It returns "" when sslmode is not specified at all, and
// "repeated" for a DSN that gives it twice, which the driver reads differently.
func databaseSSLMode(databaseURL string) string {
	if u, err := url.Parse(databaseURL); err == nil && u.Scheme != "" {
		return strings.ToLower(strings.TrimSpace(u.Query().Get("sslmode")))
	}
	mode, seen := "", 0
	for field := range strings.FieldsSeq(databaseURL) {
		if k, v, _ := strings.Cut(field, "="); k == "sslmode" {
			mode = strings.ToLower(v)
			seen++
		}
	}
	if seen > 1 {
		return "repeated"
	}
	return mode
}

// databaseURLVar names the server's main connection string.
const databaseURLVar = "DATABASE_URL"

// isPostgresURL reports whether u has a scheme the driver reads as a URL.
func isPostgresURL(u *url.URL) bool {
	return u.Scheme == "postgres" || u.Scheme == "postgresql"
}

// ValidateDatabaseSSLMode rejects a database URL, the value of the variable named
// field, that would permit an unencrypted connection outside development. An unset
// sslmode is rejected as well: libpq treats it as "prefer", which silently uses a
// plaintext connection when the server does not advertise TLS. allowInsecureLocal
// permits sslmode=disable, and nothing else, in a URL whose every host is local.
func ValidateDatabaseSSLMode(field, databaseURL, environment string, allowInsecureLocal bool) error {
	sslMode := databaseSSLMode(databaseURL)
	if IsRelaxedDeploymentEnvironment(environment) {
		if sslMode == "disable" {
			slog.Warn(field + " has sslmode=disable; connections are not encrypted")
		}
		return nil
	}
	switch {
	case secureSSLModes[sslMode]:
		return nil
	case sslMode == "":
		return &domain.ConfigError{Field: field, Message: "sslmode must be set to require, verify-ca, or verify-full in non-development environments (an unset sslmode defaults to 'prefer' and can use an unencrypted connection)"}
	case sslMode == "disable" && allowInsecureLocal:
		return validateLocalDatabaseHosts(field, databaseURL)
	default:
		return &domain.ConfigError{Field: field, Message: "sslmode=" + sslMode + " is not allowed in non-development environments; use require, verify-ca, or verify-full"}
	}
}

// validateLocalDatabaseHosts refuses a URL that can reach a server that is not
// local. It reads the hosts as the driver does: a host parameter replaces the
// ones before the path, and each of a list is tried. Only a URL is accepted, so
// that there is one way to read it.
func validateLocalDatabaseHosts(field, databaseURL string) error {
	refuse := func(why string) error {
		return &domain.ConfigError{Field: field, Message: "DATABASE_ALLOW_INSECURE_LOCAL allows sslmode=disable only " + why}
	}
	u, err := url.Parse(databaseURL)
	if err != nil || !isPostgresURL(u) {
		return refuse("in a postgres:// URL")
	}
	hosts := u.Host
	if override := u.Query()["host"]; len(override) > 0 {
		hosts = override[0]
	}
	for hostport := range strings.SplitSeq(hosts, ",") {
		host, _, err := net.SplitHostPort(hostport)
		if err != nil {
			host = strings.Trim(hostport, "[]")
		}
		if !localDatabaseHost(host) {
			return refuse("for loopback, unix socket, or single-label hosts, not " + strconv.Quote(host))
		}
	}
	return nil
}

// singleLabelHost is a name with no dot, such as a compose service. It starts
// with a letter, so no numeric form of an address matches.
var singleLabelHost = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]*$`)

func localDatabaseHost(host string) bool {
	if strings.HasPrefix(host, "/") {
		return true
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.Unmap().IsLoopback()
	}
	return singleLabelHost.MatchString(host)
}
