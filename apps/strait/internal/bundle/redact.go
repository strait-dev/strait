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
