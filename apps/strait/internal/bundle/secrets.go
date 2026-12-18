package bundle

import "slices"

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
