package api

import (
	"bytes"
	"encoding/json"

	"strait/internal/httputil"
)

func redactedStringPointer(value *string) *string {
	if value == nil {
		return nil
	}
	redacted := httputil.RedactURLForLog(*value)
	return &redacted
}

func sanitizedJobUpdateAuditChanges(req UpdateJobRequest) map[string]any {
	secretChanged := req.EndpointSigningSecret != nil || req.WebhookSecret != nil
	req.EndpointSigningSecret = nil
	req.WebhookSecret = nil
	req.EndpointURL = redactedStringPointer(req.EndpointURL)
	req.FallbackEndpointURL = redactedStringPointer(req.FallbackEndpointURL)

	raw, err := json.Marshal(req)
	if err != nil {
		return map[string]any{"marshal_error": true, "signing_credential_changed": secretChanged}
	}
	var changes map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber() // A schema may hold numbers a float64 rounds.
	if err := decoder.Decode(&changes); err != nil {
		return map[string]any{"marshal_error": true, "signing_credential_changed": secretChanged}
	}
	if changes == nil {
		changes = map[string]any{}
	}
	if secretChanged {
		changes["signing_credential_changed"] = true
	}
	return changes
}
