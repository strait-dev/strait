package rest

import (
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pipelines"
)

// snakeCase is a name of a field or a parameter, and kebabCase is a part of a path or an operation id.
var (
	snakeCase = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)
	kebabCase = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*$`)
)

// retiredWords are the names that the API gave up, with the one that took their place.
var retiredWords = map[string]string{
	"state":                 "status",
	"dlq":                   "dead_letter",
	"org_id":                "organization_id",
	"execution_mode":        "dispatch_mode",
	"execution_trace":       "dispatch_trace",
	"execution_window_cron": "run_window_cron",
	"execution_plan":        "plan",
	"group_id":              "job_group_id",
	"source_id":             "event_source_id",
	"batch_id":              "bulk_operation_id",
	"would_compensate":      "would_undo",
	"eta_seconds":           "eta_secs",
	"grace_period_minutes":  "grace_period_days",
	"expires_in_hours":      "expires_in_days",
}

// retiredPart is a word that no name may hold.
var retiredPart = regexp.MustCompile(`(^|[_-])(dlq|compensat\w*|org|billing|batch-operations)([_-]|$)`)

// oldFields are the fields that still have a retired name, as schema.field. They come from types of other modules.
// The list only gets shorter.
var oldFields = []string{}

// oldParameters are the parameters that still have a retired name. The list only gets shorter.
var oldParameters = []string{}

// savedState is the data that a run saved under a key, which is no status of anything.
var savedState = []string{"RunCheckpoint.state", "SDKCheckpointRequest.state"}

// protocolState is the state of a row of a journal. The workflow protocol names it, and the SDKs read a journal of the
// API with the code that reads one of a call.
var protocolState = []string{"JournalStep.state", "ChildRun.state"}

// Paths, ids, parameters and fields use one set of words, in one spelling.
func TestREST581_OneSetOfWords(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	document := wholeOpenAPI(t, srv)
	var oldNames []string
	for path, item := range openAPIPathsOf(t, srv) {
		for _, op := range item {
			operation := mustBe[map[string]any](t, op)
			id, _ := operation["operationId"].(string)
			assert.Regexp(t, kebabCase, id)
			assertNoRetiredWord(t, id, id)
			for _, name := range pathParamNames(path) {
				assert.NotEqual(t, "id", name, "%s: a parameter names its kind", path)
			}
			for part := range strings.SplitSeq(strings.TrimPrefix(path, "/v2/"), "/") {
				// The state of a run is data that it saved under a key.
				if strings.HasPrefix(path, "/v2/") && !strings.HasPrefix(part, "{") && part != "state" {
					assert.Regexp(t, kebabCase, part, path)
					assertNoRetiredWord(t, part, path)
				}
			}
			for _, parameter := range anySlice(operation["parameters"]) {
				p := mustBe[map[string]any](t, parameter)
				name, _ := p["name"].(string)
				switch {
				case p["in"] == "header":
				case retiredWords[name] != "":
					oldNames = append(oldNames, id+" "+name)
				default:
					assert.Regexp(t, snakeCase, name, path)
					assertNoRetiredWord(t, name, path)
				}
			}
		}
	}
	assert.ElementsMatch(t, oldParameters, oldNames)

	schemas := mustBe[map[string]any](t, mustBe[map[string]any](t, document["components"])["schemas"])
	require.NotEmpty(t, schemas)
	old := map[string]bool{}
	for name, schema := range schemas {
		walkFields(name, schema, func(field string) {
			short := field[strings.LastIndex(field, ".")+1:]
			if slices.Contains(savedState, field) || slices.Contains(protocolState, field) || short == "$schema" {
				return
			}
			if !snakeCase.MatchString(short) || retiredWords[short] != "" || retiredPart.MatchString(short) {
				old[field] = true
			}
		})
	}
	assert.ElementsMatch(t, oldFields, slices.Collect(maps.Keys(old)))
}

func assertNoRetiredWord(t *testing.T, name, where string) {
	t.Helper()
	assert.Empty(t, retiredWords[strings.ReplaceAll(name, "-", "_")], "%s: %s has a new name", where, name)
	assert.NotRegexp(t, retiredPart, name, where)
}

// walkFields calls visit with the path of each property of a schema, and of the schemas inside it.
func walkFields(at string, schema any, visit func(string)) {
	node, ok := schema.(map[string]any)
	if !ok {
		return
	}
	properties, _ := node["properties"].(map[string]any)
	for name, property := range properties {
		field := fmt.Sprintf("%s.%s", at, name)
		visit(field)
		walkFields(field, property, visit)
	}
	walkFields(at, node["items"], visit)
	walkFields(at, node["additionalProperties"], visit)
}

// untypedAnswers are the answers whose shape is the customer's own, or a file.
var untypedAnswers = []string{"export-jobs", "export-pipelines", "export-runs", "export-usage", "export-audit-events", "sdk-get-payload"}

// Every other answer says in the document which fields it has: the SDKs and the dashboard take their types from it.
func TestREST577_EveryAnswerHasAType(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	var untyped []string
	for _, item := range openAPIPathsOf(t, srv) {
		for _, op := range item {
			operation := mustBe[map[string]any](t, op)
			id, _ := operation["operationId"].(string)
			for status, answer := range mustBe[map[string]any](t, operation["responses"]) {
				content, _ := mustBe[map[string]any](t, answer)["content"].(map[string]any)
				body, ok := content["application/json"].(map[string]any)
				if !ok || !strings.HasPrefix(status, "2") {
					continue
				}
				schema, _ := body["schema"].(map[string]any)
				if schema["$ref"] == nil && schema["type"] == nil || schema["type"] == "array" {
					untyped = append(untyped, id)
				}
			}
		}
	}
	assert.ElementsMatch(t, untypedAnswers, untyped)
}

// timeWord is a name that holds an amount of time, and timeUnit the part of a name that says its unit.
var (
	timeWord = regexp.MustCompile(`(^|_)(interval|duration|timeout|delay|latency|ttl|grace|backoff|elapsed|cooldown|lag|uptime|expires_in)(_|$)`)
	timeUnit = regexp.MustCompile(`(^|_)(secs|seconds|ms|minutes|hours|days)(_|$)`)
)

// oauthTimes are the fields that RFC 8628 names, in seconds, for a device that signs in.
var oauthTimes = []string{"DeviceCodeResponse.expires_in", "DeviceCodeResponse.interval"}

// A number that holds an amount of time says its unit in its name, and none is in nanoseconds, the unit of a
// time.Duration that is written as it is.
func TestREST581_ATimeSaysItsUnit(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	var unitless []string
	for name, schema := range mustBe[map[string]any](t, mustBe[map[string]any](t, wholeOpenAPI(t, srv)["components"])["schemas"]) {
		properties, _ := mustBe[map[string]any](t, schema)["properties"].(map[string]any)
		for field, property := range properties {
			kind := fmt.Sprint(mustBe[map[string]any](t, property)["type"])
			if strings.Contains(kind, "integer") || strings.Contains(kind, "number") {
				if timeWord.MatchString(field) && !timeUnit.MatchString(field) && !slices.Contains(oauthTimes, name+"."+field) {
					unitless = append(unitless, name+"."+field)
				}
			}
		}
	}
	assert.Empty(t, unitless)

	// The form in which a canary is stored has two, so the walk finds one.
	assert.Len(t, durationsIn(reflect.TypeFor[*pipelines.AutoPromoteConfig](), "stored", map[reflect.Type]bool{}), 2)
	seen := map[reflect.Type]bool{}
	for _, op := range mountedTable(t).ops {
		for _, typ := range []reflect.Type{op.in, op.out} {
			assert.Empty(t, durationsIn(typ, op.name(), seen), "a time.Duration is written in nanoseconds: give it a unit")
		}
	}
}

// durationsIn names the fields of typ, and of the types in it, that hold a time.Duration and are written as JSON.
func durationsIn(typ reflect.Type, at string, seen map[reflect.Type]bool) []string {
	for typ != nil && (typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice || typ.Kind() == reflect.Array || typ.Kind() == reflect.Map) {
		typ = typ.Elem()
	}
	if typ == reflect.TypeFor[time.Duration]() {
		return []string{at}
	}
	if typ == nil || typ.Kind() != reflect.Struct || seen[typ] {
		return nil
	}
	seen[typ] = true
	var found []string
	for field := range typ.Fields() {
		if !field.IsExported() || field.Tag.Get("json") == "-" {
			continue
		}
		found = append(found, durationsIn(field.Type, at+" "+typ.Name()+"."+field.Name, seen)...)
	}
	return found
}
