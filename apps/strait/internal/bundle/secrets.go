package bundle

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
)

// This file is the one list of the fields of a job and a step that can hold a secret. Export and the digests
// of a diff redact them, and a diff puts the stored values back in place of the placeholders.

type urlField struct {
	name  string
	value *string
}

func jobURLs(j *JobSpec) []urlField {
	return []urlField{
		{"endpoint_url", &j.EndpointURL},
		{"fallback_endpoint_url", &j.FallbackEndpointURL},
		{"webhook_url", &j.WebhookURL},
	}
}

func redactJob(j JobSpec) JobSpec {
	for _, field := range jobURLs(&j) {
		*field.value = RedactWebhookURL(*field.value)
	}
	return j
}

func redactPipeline(p PipelineSpec) PipelineSpec {
	p.Steps = slices.Clone(p.Steps)
	for i := range p.Steps {
		step := &p.Steps[i]
		step.EventNotifyURL = RedactWebhookURL(step.EventNotifyURL)
		step.StageNotifications = redactTexts(step.StageNotifications)
	}
	return p
}

// keepJobSecrets puts the stored value where the job holds a placeholder and returns the fields for which
// there is none. stored is empty for a new job.
func keepJobSecrets(j, stored *JobSpec) (missing []string) {
	storedURLs := jobURLs(stored)
	for i, field := range jobURLs(j) {
		if !keepURL(field.value, *storedURLs[i].value) {
			missing = append(missing, field.name)
		}
	}
	return missing
}

// keepStepSecrets is keepJobSecrets for a step.
func keepStepSecrets(s, stored *PipelineStepSpec) (missing []string) {
	if !keepURL(&s.EventNotifyURL, stored.EventNotifyURL) {
		missing = append(missing, "event_notify_url")
	}
	kept, ok := keepTexts(s.StageNotifications, stored.StageNotifications)
	if !ok {
		missing = append(missing, "stage_notifications")
	}
	s.StageNotifications = kept
	return missing
}

// keepURL replaces a URL that an export made from stored with stored, and reports false when value is
// redacted and cannot be the stored one. The stored URL stays then: a placeholder is never written.
func keepURL(value *string, stored string) bool {
	if *value == stored {
		return true
	}
	// A URL that does not parse is redacted whole, so nothing more can be compared.
	known := matchesURL(*value, stored) || (*value == RedactedPlaceholder && stored != "")
	if !known && !holdsRedacted(*value) {
		return true
	}
	*value = stored
	return known
}

// redactTexts replaces every text in a JSON document. The server reads only the true and false values of
// stage_notifications, so a text there is something a customer keeps beside them.
func redactTexts(v JSONValue) JSONValue {
	if len(v) == 0 {
		return v
	}
	value, err := decodeJSON(v)
	if err != nil {
		value = RedactedPlaceholder
	}
	encoded, err := encodeJSON(mapTexts(value, func(text string) string {
		if text == "" {
			return ""
		}
		return RedactedPlaceholder
	}))
	if err != nil {
		return nil
	}
	return encoded
}

func mapTexts(value any, replace func(string) string) any {
	switch value := value.(type) {
	case string:
		return replace(value)
	case []any:
		out := make([]any, len(value))
		for i, item := range value {
			out[i] = mapTexts(item, replace)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(value))
		for key, item := range value {
			out[key] = mapTexts(item, replace)
		}
		return out
	default:
		return value
	}
}

// keepTexts puts the stored text at the place of each placeholder, and returns stored and false when one
// has no text to keep.
func keepTexts(v, stored JSONValue) (JSONValue, bool) {
	if len(v) == 0 || !holdsRedacted(string(v)) {
		return v, true
	}
	value, err := decodeJSON(v)
	if err != nil {
		return stored, false
	}
	var have any
	if len(stored) > 0 {
		if have, err = decodeJSON(stored); err != nil {
			return stored, false
		}
	}
	kept, ok := mergeTexts(value, have)
	if !ok {
		return stored, false
	}
	encoded, err := encodeJSON(kept)
	if err != nil {
		return stored, false
	}
	return encoded, true
}

func mergeTexts(value, stored any) (any, bool) {
	switch value := value.(type) {
	case string:
		if value != RedactedPlaceholder {
			return value, true
		}
		text, ok := stored.(string)
		return text, ok && text != ""
	case []any:
		return mergeList(value, stored)
	case map[string]any:
		return mergeObject(value, stored)
	default:
		return value, true
	}
}

func mergeList(value []any, stored any) (any, bool) {
	have, _ := stored.([]any)
	out := make([]any, len(value))
	for i, item := range value {
		var storedItem any
		if i < len(have) {
			storedItem = have[i]
		}
		var ok bool
		if out[i], ok = mergeTexts(item, storedItem); !ok {
			return nil, false
		}
	}
	return out, true
}

func mergeObject(value map[string]any, stored any) (any, bool) {
	have, _ := stored.(map[string]any)
	out := make(map[string]any, len(value))
	for key, item := range value {
		var ok bool
		if out[key], ok = mergeTexts(item, have[key]); !ok {
			return nil, false
		}
	}
	return out, true
}

// missingJobSecrets names the secrets a bundle says the job has and the stored job does not. The server makes
// a signing secret for each new job by itself, and calls that go to a worker are not signed with one.
func missingJobSecrets(desired, stored *JobSpec) (missing []string) {
	if stored != nil && desired.HasEndpointSigningSecret && !stored.HasEndpointSigningSecret && desired.callsEndpoint() {
		missing = append(missing, "endpoint_signing_secret")
	}
	if desired.HasWebhookSecret && (stored == nil || !stored.HasWebhookSecret) {
		missing = append(missing, "webhook_secret")
	}
	return missing
}

// CheckSecretFree refuses a bundle that holds a value an export would hide: the value of a variable, a part of a
// URL or a text of stage_notifications. It is for a bundle that is kept and shown as it is written.
func CheckSecretFree(b *Bundle) error {
	var problems problemList
	found := func(path string) {
		problems.add(path, 0, "holds a value that can be a secret, and this document is kept in clear: write "+
			RedactedPlaceholder+" in its place and set the value on the resource itself")
	}
	for i := range b.Resources.Environments {
		findVariableSecrets(b.Resources.Environments[i].Variables, indexPath(pathEnvironments, i), found)
	}
	for i := range b.Resources.Jobs {
		findJobSecrets(&b.Resources.Jobs[i], indexPath(pathJobs, i), found)
	}
	for i := range b.Resources.Pipelines {
		findStepSecrets(b.Resources.Pipelines[i].Steps, indexPath(pathPipelines, i), found)
	}
	for i := range b.Resources.WebhookSubscriptions {
		if urlHoldsSecret(b.Resources.WebhookSubscriptions[i].URL) {
			found(indexPath(pathSubscriptions, i) + ".url")
		}
	}
	slices.SortStableFunc(problems.problems, func(a, b Problem) int { return strings.Compare(a.Path, b.Path) })
	return problems.err()
}

func findVariableSecrets(variables map[string]string, path string, found func(path string)) {
	for name, value := range variables {
		if value != RedactedPlaceholder {
			found(joinPath(path+".variables", name))
		}
	}
}

func findJobSecrets(job *JobSpec, path string, found func(path string)) {
	for _, field := range jobURLs(job) {
		if urlHoldsSecret(*field.value) {
			found(joinPath(path, field.name))
		}
	}
}

func findStepSecrets(steps []PipelineStepSpec, pipeline string, found func(path string)) {
	for i := range steps {
		path := fmt.Sprintf("%s.steps[%d]", pipeline, i)
		if urlHoldsSecret(steps[i].EventNotifyURL) {
			found(path + ".event_notify_url")
		}
		if written := steps[i].StageNotifications.canonical(); string(redactTexts(written)) != string(written) {
			found(path + ".stage_notifications")
		}
	}
}

// urlHoldsSecret reports whether RedactWebhookURL would take something out of raw that is not a placeholder.
func urlHoldsSecret(raw string) bool {
	if raw == "" || raw == RedactedPlaceholder {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" || u.Fragment != "" {
		return true
	}
	if password, _ := u.User.Password(); !harmless(u.User.Username()) || !harmless(password) {
		return true
	}
	return redactPath(u.Host, u.EscapedPath()) != u.EscapedPath() || queryHoldsSecret(u.RawQuery)
}

func queryHoldsSecret(query string) bool {
	for part := range strings.SplitSeq(query, "&") {
		key, value, hasValue := strings.Cut(part, "=")
		if !hasValue {
			value = key
		}
		if text, err := url.QueryUnescape(value); err != nil || !harmless(text) {
			return true
		}
	}
	return false
}

func harmless(value string) bool { return value == "" || value == RedactedPlaceholder }
