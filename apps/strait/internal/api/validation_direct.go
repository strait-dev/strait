package api

import (
	"net/http"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"
)

// Field names used by request validation details.
const (
	fieldBatchMaxSize          = "batch_max_size"
	fieldBatchWindowSecs       = "batch_window_secs"
	fieldCronOverlapPolicy     = "cron_overlap_policy"
	fieldDebounceWindowSecs    = "debounce_window_secs"
	fieldDedupWindowSecs       = "dedup_window_secs" //nolint:gosec // field name, not a credential
	fieldDescription           = "description"
	fieldEndpointSigningSecret = "endpoint_signing_secret"
	fieldEndpointURL           = "endpoint_url"
	fieldExecutionMode         = "execution_mode"
	fieldFallbackEndpointURL   = "fallback_endpoint_url"
	fieldMaxAttempts           = "max_attempts"
	fieldMaxConcurrency        = "max_concurrency"
	fieldMaxConcurrencyPerKey  = "max_concurrency_per_key"
	fieldPoisonPillThreshold   = "poison_pill_threshold"
	fieldRateLimitMax          = "rate_limit_max"
	fieldRateLimitWindowSecs   = "rate_limit_window_secs"
	fieldRetryPriorityBoost    = "retry_priority_boost"
	fieldRetryStrategy         = "retry_strategy"
	fieldRunTimeoutSecs        = "run_timeout_secs"
	fieldRunTTLSecs            = "run_ttl_secs"
	fieldSignatureAlgorithm    = "signature_algorithm"
	fieldSignatureHeader       = "signature_header"
	fieldSourceVersion         = "source_version"
	fieldSteps                 = "steps"
	fieldTargetVersion         = "target_version"
	fieldTimeoutSecs           = "timeout_secs"
	fieldVersionPolicy         = "version_policy"
	fieldWebhookSecret         = "webhook_secret"
)

// Request validation tag names.
const (
	validationTagMax      = "max"
	validationTagMin      = "min"
	validationTagOneOf    = "oneof"
	validationTagRequired = "required"
	validationTagURL      = "url"
)

// Request validation bounds, matching the validate tags on the request structs.
const (
	validationMaxAttempts          = 100
	validationMaxDescriptionLength = 2000
	validationMaxNameLength        = 255
	validationMaxRetryBoost        = 10
	validationMaxRunTimeoutSecs    = 2_592_000
	validationMaxTrafficPct        = 100
	validationMinPositive          = 1
	validationSecretMaxLength      = 4096
	validationSecretMinLength      = 16
)

// Allowed values of the request enums, matching their validate tags.
var (
	allowedEventSourceSignatureAlgorithms = []string{signatureAlgorithmHMACSHA256, signatureAlgorithmStripeV1, signatureAlgorithmGitHubSHA256}
	allowedEventSubscriptionTargetTypes   = []string{fieldJob, fieldPipeline}
	allowedRetryStrategies                = []string{"exponential", "linear", "fixed", "custom"}
	allowedJobVersionPolicies             = []string{"pin"}
	allowedPipelineVersionPolicies        = []string{"pin", "latest", "minor"}
	allowedCronOverlapPolicies            = []string{"allow", "skip", "cancel_running"}
	allowedExecutionModes                 = []string{"http", "worker"}
)

// requestFieldValidator checks the validate tags of a request without the
// reflection validator and answers the same validation_failed 422 shape.
type requestFieldValidator struct {
	details []string
}

func (v *requestFieldValidator) fail(field, tag string) {
	v.details = append(v.details, field+": failed on '"+tag+"'")
}

func (v *requestFieldValidator) err() error {
	if len(v.details) == 0 {
		return nil
	}
	return &typedAPIError{
		status: http.StatusUnprocessableEntity,
		apiError: APIError{
			Code:    ErrorCodeValidationFailed,
			Message: validationFailedMessage,
			Details: v.details,
		},
	}
}

func (v *requestFieldValidator) requiredString(field, value string) {
	if value == "" {
		v.fail(field, validationTagRequired)
	}
}

func (v *requestFieldValidator) requiredStringMax(field, value string) {
	switch {
	case value == "":
		v.fail(field, validationTagRequired)
	case utf8.RuneCountInString(value) > validationMaxNameLength:
		v.fail(field, validationTagMax)
	}
}

func (v *requestFieldValidator) requiredStringOneOf(field, value string, allowed []string) {
	switch {
	case value == "":
		v.fail(field, validationTagRequired)
	case !slices.Contains(allowed, value):
		v.fail(field, validationTagOneOf)
	}
}

func (v *requestFieldValidator) optionalStringMax(field, value string, maxLen int) {
	if utf8.RuneCountInString(value) > maxLen {
		v.fail(field, validationTagMax)
	}
}

func (v *requestFieldValidator) optionalStringRange(field, value string, minLen, maxLen int) {
	if value == "" {
		return
	}
	n := utf8.RuneCountInString(value)
	switch {
	case n < minLen:
		v.fail(field, validationTagMin)
	case n > maxLen:
		v.fail(field, validationTagMax)
	}
}

func (v *requestFieldValidator) optionalStringOneOf(field, value string, allowed []string) {
	if value == "" || slices.Contains(allowed, value) {
		return
	}
	v.fail(field, validationTagOneOf)
}

func (v *requestFieldValidator) optionalStringURL(field, value string) {
	if value == "" || isValidRequestURL(value) {
		return
	}
	v.fail(field, validationTagURL)
}

func (v *requestFieldValidator) optionalPointerStringOneOf(field string, value *string, allowed []string) {
	if value == nil {
		return
	}
	if !slices.Contains(allowed, *value) {
		v.fail(field, validationTagOneOf)
	}
}

func (v *requestFieldValidator) optionalPointerStringRange(field string, value *string, minLen, maxLen int) {
	if value == nil {
		return
	}
	n := utf8.RuneCountInString(*value)
	switch {
	case n < minLen:
		v.fail(field, validationTagMin)
	case n > maxLen:
		v.fail(field, validationTagMax)
	}
}

func (v *requestFieldValidator) optionalPointerStringURL(field string, value *string) {
	if value == nil || isValidRequestURL(*value) {
		return
	}
	v.fail(field, validationTagURL)
}

func (v *requestFieldValidator) optionalIntMin(field string, value, minVal int) {
	if value == 0 {
		return
	}
	if value < minVal {
		v.fail(field, validationTagMin)
	}
}

func (v *requestFieldValidator) optionalIntRange(field string, value, minVal, maxVal int) {
	if value == 0 {
		return
	}
	switch {
	case value < minVal:
		v.fail(field, validationTagMin)
	case value > maxVal:
		v.fail(field, validationTagMax)
	}
}

func (v *requestFieldValidator) requiredIntMin(field string, value, minVal int) {
	switch {
	case value == 0:
		v.fail(field, validationTagRequired)
	case value < minVal:
		v.fail(field, validationTagMin)
	}
}

func (v *requestFieldValidator) intRange(field string, value, minVal, maxVal int) {
	switch {
	case value < minVal:
		v.fail(field, validationTagMin)
	case value > maxVal:
		v.fail(field, validationTagMax)
	}
}

func (v *requestFieldValidator) optionalPointerIntMin(field string, value *int, minVal int) {
	if value == nil {
		return
	}
	if *value < minVal {
		v.fail(field, validationTagMin)
	}
}

func (v *requestFieldValidator) optionalPointerIntRange(field string, value *int, minVal, maxVal int) {
	if value == nil {
		return
	}
	switch {
	case *value < minVal:
		v.fail(field, validationTagMin)
	case *value > maxVal:
		v.fail(field, validationTagMax)
	}
}

func (v *requestFieldValidator) requiredSlice(field string, isNil bool) {
	if isNil {
		v.fail(field, validationTagRequired)
	}
}

// isValidRequestURL matches the go-playground url validator.
func isValidRequestURL(raw string) bool {
	s := strings.ToLower(raw)
	if s == "" {
		return false
	}
	parsed, err := url.Parse(s)
	if err != nil || parsed.Scheme == "" {
		return false
	}
	if parsed.Scheme == "file" {
		return parsed.Path != "" && parsed.Path != "/"
	}
	return parsed.Host != "" || parsed.Fragment != "" || parsed.Opaque != ""
}

// validateCreateJobRequest checks the validate tags on CreateJobRequest.
func validateCreateJobRequest(req *CreateJobRequest) error {
	var v requestFieldValidator
	v.requiredString(fieldProjectID, req.ProjectID)
	v.requiredStringMax(fieldName, req.Name)
	v.requiredStringMax(fieldSlug, req.Slug)
	v.optionalStringMax(fieldDescription, req.Description, validationMaxDescriptionLength)
	v.optionalStringURL(fieldEndpointURL, req.EndpointURL)
	v.optionalStringRange(fieldEndpointSigningSecret, req.EndpointSigningSecret, validationSecretMinLength, validationSecretMaxLength)
	v.optionalStringRange(fieldWebhookSecret, req.WebhookSecret, validationSecretMinLength, validationSecretMaxLength)
	v.optionalStringURL(fieldFallbackEndpointURL, req.FallbackEndpointURL)
	v.optionalIntRange(fieldMaxAttempts, req.MaxAttempts, validationMinPositive, validationMaxAttempts)
	v.optionalIntMin(fieldTimeoutSecs, req.TimeoutSecs, validationMinPositive)
	v.optionalIntMin(fieldMaxConcurrency, req.MaxConcurrency, 0)
	v.optionalIntMin(fieldMaxConcurrencyPerKey, req.MaxConcurrencyPerKey, 0)
	v.optionalIntMin(fieldRateLimitMax, req.RateLimitMax, 0)
	v.optionalIntMin(fieldRateLimitWindowSecs, req.RateLimitWindowSecs, 0)
	v.optionalIntMin(fieldDedupWindowSecs, req.DedupWindowSecs, 0)
	v.optionalIntMin(fieldRunTTLSecs, req.RunTTLSecs, 0)
	v.optionalStringOneOf(fieldRetryStrategy, req.RetryStrategy, allowedRetryStrategies)
	v.optionalIntRange(fieldRunTimeoutSecs, req.RunTimeoutSecs, 0, validationMaxRunTimeoutSecs)
	v.optionalIntRange(fieldRetryPriorityBoost, req.RetryPriorityBoost, 0, validationMaxRetryBoost)
	v.optionalStringOneOf(fieldVersionPolicy, req.VersionPolicy, allowedJobVersionPolicies)
	v.optionalStringOneOf(fieldCronOverlapPolicy, req.CronOverlapPolicy, allowedCronOverlapPolicies)
	v.optionalIntMin(fieldDebounceWindowSecs, req.DebounceWindowSecs, 0)
	v.optionalIntMin(fieldBatchWindowSecs, req.BatchWindowSecs, 0)
	v.optionalIntMin(fieldBatchMaxSize, req.BatchMaxSize, 0)
	v.optionalStringOneOf(fieldExecutionMode, req.ExecutionMode, allowedExecutionModes)
	v.optionalPointerIntMin(fieldPoisonPillThreshold, req.PoisonPillThreshold, validationMinPositive)
	return v.err()
}

// validateUpdateJobRequestFields checks the validate tags on UpdateJobRequest.
func validateUpdateJobRequestFields(req UpdateJobRequest) error {
	var v requestFieldValidator
	v.optionalPointerStringURL(fieldEndpointURL, req.EndpointURL)
	v.optionalPointerStringRange(fieldEndpointSigningSecret, req.EndpointSigningSecret, validationSecretMinLength, validationSecretMaxLength)
	v.optionalPointerStringRange(fieldWebhookSecret, req.WebhookSecret, validationSecretMinLength, validationSecretMaxLength)
	v.optionalPointerStringURL(fieldFallbackEndpointURL, req.FallbackEndpointURL)
	v.optionalPointerIntRange(fieldMaxAttempts, req.MaxAttempts, validationMinPositive, validationMaxAttempts)
	v.optionalPointerIntMin(fieldTimeoutSecs, req.TimeoutSecs, validationMinPositive)
	v.optionalPointerIntMin(fieldMaxConcurrency, req.MaxConcurrency, 0)
	v.optionalPointerIntMin(fieldMaxConcurrencyPerKey, req.MaxConcurrencyPerKey, 0)
	v.optionalPointerIntMin(fieldRateLimitMax, req.RateLimitMax, 0)
	v.optionalPointerIntMin(fieldRateLimitWindowSecs, req.RateLimitWindowSecs, 0)
	v.optionalPointerIntMin(fieldDedupWindowSecs, req.DedupWindowSecs, 0)
	v.optionalPointerIntMin(fieldRunTTLSecs, req.RunTTLSecs, 0)
	v.optionalPointerStringOneOf(fieldRetryStrategy, req.RetryStrategy, allowedRetryStrategies)
	v.optionalPointerIntRange(fieldRunTimeoutSecs, req.RunTimeoutSecs, 0, validationMaxRunTimeoutSecs)
	v.optionalPointerIntRange(fieldRetryPriorityBoost, req.RetryPriorityBoost, 0, validationMaxRetryBoost)
	v.optionalPointerStringOneOf(fieldVersionPolicy, req.VersionPolicy, allowedJobVersionPolicies)
	v.optionalPointerStringOneOf(fieldCronOverlapPolicy, req.CronOverlapPolicy, allowedCronOverlapPolicies)
	v.optionalPointerIntMin(fieldDebounceWindowSecs, req.DebounceWindowSecs, 0)
	v.optionalPointerIntMin(fieldBatchWindowSecs, req.BatchWindowSecs, 0)
	v.optionalPointerIntMin(fieldBatchMaxSize, req.BatchMaxSize, 0)
	v.optionalPointerStringOneOf(fieldExecutionMode, req.ExecutionMode, allowedExecutionModes)
	v.optionalPointerIntMin(fieldPoisonPillThreshold, req.PoisonPillThreshold, validationMinPositive)
	return v.err()
}

// validateCreateEventSourceRequest checks the validate tags on CreateEventSourceRequest.
func validateCreateEventSourceRequest(req *CreateEventSourceRequest) error {
	var v requestFieldValidator
	v.requiredString(fieldProjectID, req.ProjectID)
	v.requiredStringMax(fieldName, req.Name)
	v.optionalStringMax(fieldDescription, req.Description, validationMaxDescriptionLength)
	v.optionalStringRange(fieldSignatureHeader, req.SignatureHeader, 0, validationMaxNameLength)
	v.optionalStringOneOf(fieldSignatureAlgorithm, req.SignatureAlgorithm, allowedEventSourceSignatureAlgorithms)
	return v.err()
}

// validateUpdateEventSourceRequest checks the validate tags on UpdateEventSourceRequest.
func validateUpdateEventSourceRequest(req *UpdateEventSourceRequest) error {
	var v requestFieldValidator
	v.optionalPointerStringRange(fieldName, req.Name, 0, validationMaxNameLength)
	v.optionalPointerStringRange(fieldDescription, req.Description, 0, validationMaxDescriptionLength)
	v.optionalPointerStringRange(fieldSignatureHeader, req.SignatureHeader, 0, validationMaxNameLength)
	v.optionalPointerStringOneOf(fieldSignatureAlgorithm, req.SignatureAlgorithm, allowedEventSourceSignatureAlgorithms)
	return v.err()
}

// validateSubscribeToEventSourceRequest checks the validate tags on SubscribeToEventSourceRequest.
func validateSubscribeToEventSourceRequest(req *SubscribeToEventSourceRequest) error {
	var v requestFieldValidator
	v.requiredStringOneOf(fieldTargetType, req.TargetType, allowedEventSubscriptionTargetTypes)
	v.requiredString(fieldTargetID, req.TargetID)
	return v.err()
}

// validateCreatePipelineRequest checks the validate tags on createPipelineRequest.
func validateCreatePipelineRequest(req *createPipelineRequest) error {
	var v requestFieldValidator
	v.requiredString(fieldProjectID, req.ProjectID)
	v.requiredStringMax(fieldName, req.Name)
	v.requiredStringMax(fieldSlug, req.Slug)
	v.optionalStringMax(fieldDescription, req.Description, validationMaxDescriptionLength)
	v.optionalStringOneOf(fieldVersionPolicy, req.VersionPolicy, allowedPipelineVersionPolicies)
	v.optionalStringOneOf(fieldCronOverlapPolicy, req.CronOverlapPolicy, allowedCronOverlapPolicies)
	return v.err()
}

// validateUpdatePipelineRequest checks the validate tags on updatePipelineRequest.
func validateUpdatePipelineRequest(req *updatePipelineRequest) error {
	var v requestFieldValidator
	v.optionalPointerStringOneOf(fieldVersionPolicy, req.VersionPolicy, allowedPipelineVersionPolicies)
	v.optionalPointerStringOneOf(fieldCronOverlapPolicy, req.CronOverlapPolicy, allowedCronOverlapPolicies)
	return v.err()
}

// validateDryRunPipelineRequest checks the validate tags on dryRunPipelineRequest.
func validateDryRunPipelineRequest(req *dryRunPipelineRequest) error {
	var v requestFieldValidator
	v.requiredSlice(fieldSteps, req.Steps == nil)
	return v.err()
}

// validateCreateCanaryDeploymentRequest checks the validate tags on CreateCanaryDeploymentRequest.
func validateCreateCanaryDeploymentRequest(req *CreateCanaryDeploymentRequest) error {
	var v requestFieldValidator
	v.requiredString(fieldPipelineID, req.PipelineID)
	v.requiredIntMin(fieldSourceVersion, req.SourceVersion, validationMinPositive)
	v.requiredIntMin(fieldTargetVersion, req.TargetVersion, validationMinPositive)
	v.intRange(fieldTrafficPct, req.TrafficPct, 0, validationMaxTrafficPct)
	return v.err()
}

// validateUpdateCanaryRequest checks the validate tags on UpdateCanaryRequest.
func validateUpdateCanaryRequest(req *UpdateCanaryRequest) error {
	var v requestFieldValidator
	v.intRange(fieldTrafficPct, req.TrafficPct, 0, validationMaxTrafficPct)
	return v.err()
}
