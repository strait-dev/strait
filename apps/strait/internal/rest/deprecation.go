package rest

import (
	"net/http"
	"strconv"
	"time"
)

// deprecationWindow is how many months a deprecated route still works. The release policy promises it to every client.
const deprecationWindow = 12

// Deprecation is when a route was deprecated and when it goes.
type Deprecation struct {
	Since, Until time.Time
}

// keepsWindow reports whether clients get the time that the release policy promises.
func (d *Deprecation) keepsWindow() bool {
	return !d.Since.IsZero() && !d.Until.Before(d.Since.AddDate(0, deprecationWindow, 0))
}

// step tells every caller of the route, in the headers of RFC 9745 and RFC 8594, and then serves it as before.
func (d *Deprecation) step() Guard {
	since := "@" + strconv.FormatInt(d.Since.Unix(), 10)
	until := d.Until.UTC().Format(http.TimeFormat)
	return Guard{"deprecation", func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Deprecation", since)
			w.Header().Set("Sunset", until)
			next.ServeHTTP(w, r)
		})
	}}
}
