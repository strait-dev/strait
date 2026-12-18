package bundle

import (
	"net/url"
	"strings"

	"strait/internal/crypto"
)

// RedactWebhookURL returns raw without what in it can be a secret: the user name and the password, the value
// of each query key, a query part that has no key, and a part of the path that has a known secret format.
// Query keys, their order, the scheme, the host and the rest of the path are kept. An empty URL stays empty.
// A URL that does not parse is replaced whole, because it cannot be redacted safely.
func RedactWebhookURL(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return RedactedPlaceholder
	}
	if u.User != nil {
		if _, hasPassword := u.User.Password(); hasPassword {
			u.User = url.UserPassword(RedactedPlaceholder, RedactedPlaceholder)
		} else {
			u.User = url.User(RedactedPlaceholder)
		}
	}
	if redacted := redactPath(u.Host, u.EscapedPath()); redacted != u.EscapedPath() {
		if u.Path, err = url.PathUnescape(redacted); err != nil {
			return RedactedPlaceholder
		}
		u.RawPath = redacted
	}
	u.RawQuery = redactQuery(u.RawQuery)
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

// redactPath replaces each segment of an escaped path that has a known secret format. A format can also span
// the host and the path, such as the address of a Slack webhook: its secret is the last segment.
func redactPath(host, escaped string) string {
	segments := strings.Split(escaped, "/")
	last, found := -1, false
	for i, segment := range segments {
		if segment == "" {
			continue
		}
		last = i
		if text, err := url.PathUnescape(segment); err != nil || crypto.HoldsSecretShape(text) {
			segments[i] = url.PathEscape(RedactedPlaceholder)
			found = true
		}
	}
	if !found && last >= 0 && crypto.HoldsSecretShape(strings.ToLower(host)+strings.Join(segments, "/")) {
		segments[last] = url.PathEscape(RedactedPlaceholder)
	}
	return strings.Join(segments, "/")
}

func redactQuery(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	parts := strings.Split(rawQuery, "&")
	for i, part := range parts {
		key, _, hasValue := strings.Cut(part, "=")
		switch {
		case hasValue:
			parts[i] = key + "=" + url.QueryEscape(RedactedPlaceholder)
		case part != "":
			parts[i] = url.QueryEscape(RedactedPlaceholder)
		}
	}
	return strings.Join(parts, "&")
}

// holdsRedacted reports whether some part of a URL was replaced by an export.
func holdsRedacted(raw string) bool {
	upper := strings.ToUpper(raw)
	return strings.Contains(upper, RedactedPlaceholder) || strings.Contains(upper, url.QueryEscape(RedactedPlaceholder))
}

// matchesURL reports whether stored can be the URL that raw was exported from: they are equal
// wherever raw is not redacted. A URL that was redacted whole matches nothing.
func matchesURL(raw, stored string) bool {
	redacted := RedactWebhookURL(raw)
	if redacted == "" || redacted == RedactedPlaceholder || redacted != RedactWebhookURL(stored) {
		return false
	}
	want, errWant := url.Parse(raw)
	have, errHave := url.Parse(stored)
	if errWant != nil || errHave != nil {
		return false
	}
	if want.Fragment != "" && want.Fragment != have.Fragment {
		return false
	}
	return matchesUser(want.User, have.User) &&
		matchesParts(want.EscapedPath(), have.EscapedPath(), "/") &&
		matchesParts(want.RawQuery, have.RawQuery, "&")
}

func matchesUser(want, have *url.Userinfo) bool {
	if name := want.Username(); name != RedactedPlaceholder && name != have.Username() {
		return false
	}
	password, _ := want.Password()
	stored, _ := have.Password()
	return password == RedactedPlaceholder || password == stored
}

// matchesParts takes two paths or two queries whose redacted forms are equal, so they have as many parts.
func matchesParts(want, have, separator string) bool {
	haveParts := strings.Split(have, separator)
	for i, part := range strings.Split(want, separator) {
		if part != haveParts[i] && !holdsRedacted(part) {
			return false
		}
	}
	return true
}
