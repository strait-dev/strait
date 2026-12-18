package bundle

import (
	"net/url"
	"strings"
)

// RedactWebhookURL returns raw with every query value and any userinfo
// password replaced by RedactedPlaceholder, so a token carried in a webhook
// URL never reaches a bundle. Query keys, their order, the scheme, host and
// path are kept. An empty URL stays empty. A URL that does not parse is
// replaced whole, because it cannot be redacted safely.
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
			u.User = url.UserPassword(u.User.Username(), RedactedPlaceholder)
		}
	}
	u.RawQuery = redactQuery(u.RawQuery)
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

func redactQuery(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	parts := strings.Split(rawQuery, "&")
	for i, part := range parts {
		key, _, hasValue := strings.Cut(part, "=")
		if hasValue {
			parts[i] = key + "=" + url.QueryEscape(RedactedPlaceholder)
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
	return matchesPassword(want.User, have.User) && matchesQuery(want.RawQuery, have.RawQuery)
}

func matchesPassword(want, have *url.Userinfo) bool {
	password, ok := want.Password()
	if !ok || password == RedactedPlaceholder {
		return true
	}
	stored, _ := have.Password()
	return stored == password
}

// matchesQuery takes two queries whose redacted forms are equal, so they have the same keys in the
// same order.
func matchesQuery(want, have string) bool {
	haveParts := strings.Split(have, "&")
	for i, part := range strings.Split(want, "&") {
		if part != haveParts[i] && !holdsRedacted(part) {
			return false
		}
	}
	return true
}
