package api

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"strait/internal/bundle"
	"strait/internal/domain"
)

// A bundle calls a setting what a request calls it, so one is copied to the other by its JSON name. These are
// the fields of a bundle that no request has: what is a slug here and an id there, and what is set elsewhere.
var (
	jobFieldsApart      = []string{"environment_slug", "group_slug", "retry_policy", "webhook_url", "has_endpoint_signing_secret", "has_webhook_secret"}
	pipelineFieldsApart = []string{"environment_slug", "steps"}
	stepFieldsApart     = []string{"job_slug", "compensation_job_slug", "sub_pipeline_slug"}
)

func allBut(apart []string) func(string) bool {
	return func(name string) bool { return !slices.Contains(apart, name) }
}

func theseBut(fields, apart []string) func(string) bool {
	return func(name string) bool { return slices.Contains(fields, name) && !slices.Contains(apart, name) }
}

// copySettings copies the fields of spec that wants names to request. Both are pointers to structs. A pointer
// field of the request is always set, also to a zero value, because a missing setting is a setting too.
func copySettings(request, spec any, wants func(name string) bool) error {
	to := jsonFields(reflect.ValueOf(request).Elem())
	for name, value := range jsonFields(reflect.ValueOf(spec).Elem()) {
		if !wants(name) {
			continue
		}
		if field, ok := to[name]; !ok || !setSetting(field, value) {
			return fmt.Errorf("%T cannot hold the field %s of %T", request, name, spec)
		}
	}
	return nil
}

func jsonFields(v reflect.Value) map[string]reflect.Value {
	fields := make(map[string]reflect.Value, v.NumField())
	for i := range v.NumField() {
		name, _, _ := strings.Cut(v.Type().Field(i).Tag.Get("json"), ",")
		fields[name] = v.Field(i)
	}
	return fields
}

func setSetting(to, from reflect.Value) bool {
	if from.Kind() == reflect.Pointer {
		if from.IsNil() {
			to.SetZero()
			return true
		}
		from = from.Elem()
	}
	target := to
	if to.Kind() == reflect.Pointer {
		target = reflect.New(to.Type().Elem()).Elem()
	}
	// An int converts to a string of one letter, so the kinds have to agree.
	if from.Kind() != target.Kind() || !from.CanConvert(target.Type()) {
		return false
	}
	target.Set(from.Convert(target.Type()))
	if to.Kind() == reflect.Pointer {
		to.Set(target.Addr())
	}
	return true
}

func jobRetryPolicy(spec *bundle.JobSpec) *domain.RetryPolicy {
	if spec.RetryPolicy == nil {
		return nil
	}
	return new(spec.RetryPolicy.Policy())
}

// clearJobSettings empties the settings of job that fields names, spec leaves out and a request cannot empty.
// It returns the fields that are left for the request.
func clearJobSettings(job *domain.Job, spec *bundle.JobSpec, fields []string) []string {
	return slices.DeleteFunc(slices.Clone(fields), func(field string) bool {
		switch {
		case field == "endpoint_url" && spec.EndpointURL == "":
			job.EndpointURL = ""
		case field == "fallback_endpoint_url" && spec.FallbackEndpointURL == "":
			job.FallbackEndpointURL = ""
		case field == "retry_strategy" && spec.RetryStrategy == "":
			job.RetryStrategy = ""
		case field == "retry_policy" && spec.RetryPolicy == nil:
			job.RetryPolicy = nil
		case field == "poison_pill_threshold" && spec.PoisonPillThreshold == nil:
			job.PoisonPillThreshold = nil
		default:
			return false
		}
		return true
	})
}
