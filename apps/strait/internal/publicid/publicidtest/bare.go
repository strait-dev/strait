// Package publicidtest finds the ids in a sent message that have no prefix.
package publicidtest

import (
	"encoding/json"
	"net/http"
	"regexp"
	"slices"
	"strconv"
)

var uuidText = regexp.MustCompile(`(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

// Bare returns the path of every field of a JSON message, such as "target.id" or "items[0].id", whose text or key
// holds a UUID. A message that is no JSON is one text with the path "".
func Bare(message []byte) []string {
	var value any
	if err := json.Unmarshal(message, &value); err != nil {
		value = string(message)
	}
	found := bare(nil, "", value)
	slices.Sort(found)
	return found
}

// BareHeaders returns the names of the headers whose value holds a UUID.
func BareHeaders(headers http.Header) []string {
	var found []string
	for name, values := range headers {
		if slices.ContainsFunc(values, uuidText.MatchString) {
			found = append(found, name)
		}
	}
	slices.Sort(found)
	return found
}

func bare(found []string, path string, value any) []string {
	switch v := value.(type) {
	case string:
		if uuidText.MatchString(v) {
			found = append(found, path)
		}
	case []any:
		for i, item := range v {
			found = bare(found, path+"["+strconv.Itoa(i)+"]", item)
		}
	case map[string]any:
		for key, item := range v {
			inner := key
			if path != "" {
				inner = path + "." + key
			}
			if uuidText.MatchString(key) {
				found = append(found, inner)
			}
			found = bare(found, inner, item)
		}
	}
	return found
}
