package rest

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/usage"
	"strait/internal/workflows"
)

// answeredCodes are the codes that an answer of the API can carry: those of the rest package, those
// of the workflows service that workflowAPIError passes on, and those that a handler sets itself.
var answeredCodes = []string{
	ErrorCodeBadRequest, ErrorCodeAuthenticationRequired, ErrorCodeForbidden, ErrorCodeNotFound,
	ErrorCodeConflict, ErrorCodeInvalidRunStatus, ErrorCodeNotSupportedForKind, ErrorCodeGone,
	ErrorCodeLengthRequired, ErrorCodePayloadTooLarge, ErrorCodeValidationFailed, ErrorCodeRateLimited,
	ErrorCodeLimitExceeded, ErrorCodeEnqueueThrottled, ErrorCodeInternalError, ErrorCodeNotImplemented,
	ErrorCodeServiceUnavailable, ErrorCodeServiceDegraded, ErrorCodeMethodNotAllowed, ErrorCodeGatewayTimeout,
	ErrorCodeAnalyticsNotConfigured, ErrorCodeAnalyticsUnavailable, ErrorCodeAnalyticsTimeout,
	workflows.CodeBadRequest, workflows.CodeUpgradeRequired, workflows.CodeServerOlder,
	workflows.CodeAuthentication, workflows.CodeForbidden, workflows.CodeNotFound, workflows.CodeClaimLost,
	workflows.CodeCodeChanged, workflows.CodeTooManySteps, workflows.CodeRunEnded, workflows.CodeTooLarge,
	workflows.CodeValueMissing, workflows.CodeUnsupportedStepType, workflows.CodeRateLimited,
	workflows.CodeInternal, workflows.CodeUnavailable, workflows.CodeConflict,
	workflows.CodeCodeVersionConflict, workflows.CodeURLNotAllowed,
	usage.CodeLimitExceeded, usage.CodeServiceDegraded, usage.CodeRunCostCapExceeded,
	"result_schema_validation_failed",
}

func schemaOf(t *testing.T, srv *Server, name string) map[string]any {
	t.Helper()
	schemas := mustBe[map[string]any](t, mustBe[map[string]any](t, wholeOpenAPI(t, srv)["components"])["schemas"])
	require.Contains(t, schemas, name)
	return mustBe[map[string]any](t, schemas[name])
}

// The list of error codes in the document holds every code that an answer can carry.
func TestREST581_TheErrorCodesAreThoseOfTheAnswers(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	code := mustBe[map[string]any](t, mustBe[map[string]any](t, schemaOf(t, srv, "APIError")["properties"])["code"])
	enum := mustBe[[]any](t, code["enum"])
	listed := make([]string, 0, len(enum))
	for _, value := range enum {
		listed = append(listed, fmt.Sprint(value))
	}
	for _, answered := range answeredCodes {
		assert.Contains(t, listed, answered)
	}
}

// A PATCH of the project settings allows null where null resets a setting, and not where null is refused.
func TestREST581_ANullResetsASettingAndTheSchemaSaysSo(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	properties := mustBe[map[string]any](t, schemaOf(t, srv, "UpdateProjectSettingsRequest")["properties"])
	nullable := func(field string) bool {
		property := mustBe[map[string]any](t, properties[field])
		if kinds, ok := property["type"].([]any); ok {
			return slices.Contains(kinds, any("null"))
		}
		for _, choice := range mustBeOr(property["anyOf"]) {
			if mustBe[map[string]any](t, choice)["type"] == "null" {
				return true
			}
		}
		return false
	}
	for _, field := range []string{"max_key_lifetime_days", "retention_runs_days", "hidden_fields", "preferences"} {
		assert.True(t, nullable(field), field)
	}
	for _, field := range []string{"timezone", "retention_record_forever"} {
		assert.False(t, nullable(field), field)
	}
}

// No schema of the document names a type that JSON Schema does not have.
func TestREST581_EveryTypeOfTheDocumentHasAName(t *testing.T) {
	t.Parallel()
	known := []any{"array", "boolean", "integer", "null", "number", "object", "string"}
	var check func(path string, node any)
	check = func(path string, node any) {
		switch value := node.(type) {
		case map[string]any:
			for name, child := range value {
				if kinds, ok := child.([]any); ok && name == "type" {
					assert.Subset(t, known, kinds, path)
				}
				check(path+"/"+name, child)
			}
		case []any:
			for i, child := range value {
				check(fmt.Sprintf("%s/%d", path, i), child)
			}
		}
	}
	check("", wholeOpenAPI(t, newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)))
}

func mustBeOr(value any) []any {
	list, _ := value.([]any)
	return list
}

// A new deployment version requires only what the handler requires.
func TestREST581_ADeploymentVersionRequiresWhatTheCodeRequires(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	assert.ElementsMatch(t, []any{"environment", "artifact_uri"}, schemaOf(t, srv, "CreateDeploymentVersionRequest")["required"])
}

// The answer to a sent event names each outcome as a read of the event does.
func TestREST581_ASentEventAnswersAsItsReadDoes(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	results := mustBe[map[string]any](t, mustBe[map[string]any](t, schemaOf(t, srv, "SendEventsResponse")["properties"])["results"])
	items := mustBe[map[string]any](t, results["items"])
	assert.Equal(t, "#/components/schemas/EventOutcome", items["$ref"])
	outcome := mustBe[map[string]any](t, schemaOf(t, srv, "EventOutcome")["properties"])
	assert.Contains(t, outcome, "event_trigger_id")
	assert.NotContains(t, outcome, "subscription_id")
}
