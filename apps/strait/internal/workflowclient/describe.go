package workflowclient

import (
	"encoding/json/jsontext"
	"net/http"
	"slices"
	"strings"
)

// The describe call. Strait sends it when a person syncs an endpoint (POST /v2/endpoints/sync): a POST with the
// header X-Strait-Call: describe, a run id of the form dsc_<ulid>, the body {"type":"describe"}, and the signature of
// every call. serve() checks the signature first, then answers with what it runs.
const (
	// HeaderCall marks the kind of a call that is not a run. Only "describe" is known.
	HeaderCall = "X-Strait-Call"
	// CallDescribe is the value of HeaderCall on a describe call.
	CallDescribe = "describe"
	// DescribeRunPrefix starts the run id of a describe call, and of no other call. The header is not signed and
	// the run id is, so a signed run call sent again with the describe header is refused, and so is the reverse.
	DescribeRunPrefix = "dsc_"
)

// Description is what serve() answers a describe call with, beside the protocol and the code version, which the
// handler has already. It has the shape of POST /v2/workflows/register.
type Description struct {
	// SDK names the SDK and its version, such as "@strait/ts@0.7.0".
	SDK string
	// URL is the address of this one build, when its host has one. Empty answers null.
	URL string
	// Workflows are the workflows this build runs. Nil lists each workflow of the handler by its slug alone.
	Workflows []DescribedWorkflow
	// Jobs are the jobs this build runs.
	Jobs []DescribedJob
}

// DescribedWorkflow is one workflow of a description, as a registration names it, with the schema of its output.
type DescribedWorkflow struct {
	Slug              string         `json:"slug"`
	Name              string         `json:"name,omitempty"`
	Description       string         `json:"description,omitempty"`
	InputSchema       jsontext.Value `json:"input_schema,omitempty"`
	ResultSchema      jsontext.Value `json:"result_schema,omitempty"`
	Retry             jsontext.Value `json:"retry,omitempty"`
	BudgetMS          int64          `json:"budget_ms,omitzero"`
	TimeoutMS         int64          `json:"timeout_ms,omitzero"`
	RunTimeoutMS      int64          `json:"run_timeout_ms,omitzero"`
	VersionGonePolicy string         `json:"version_gone_policy,omitempty"`

	Schedules []DescribedSchedule `json:"schedules,omitempty"`
}

// DescribedJob is one job of a description. A schema it does not have is null.
type DescribedJob struct {
	DescribedJobSettings

	Slug         string         `json:"slug"`
	InputSchema  jsontext.Value `json:"input_schema"`
	ResultSchema jsontext.Value `json:"result_schema"`

	Schedules []DescribedSchedule `json:"schedules,omitempty"`
}

// DescribedJobSettings are the settings of a job, each there only when the code sets it.
type DescribedJobSettings struct {
	MaxAttempts          *int           `json:"max_attempts,omitzero"`
	RetryPolicy          jsontext.Value `json:"retry_policy,omitzero"`
	TimeoutSecs          *int           `json:"timeout_secs,omitzero"`
	RunTimeoutSecs       *int           `json:"run_timeout_secs,omitzero"`
	RunTTLSecs           *int           `json:"run_ttl_secs,omitzero"`
	QueueName            *string        `json:"queue_name,omitzero"`
	MaxConcurrency       *int           `json:"max_concurrency,omitzero"`
	MaxConcurrencyPerKey *int           `json:"max_concurrency_per_key,omitzero"`
	RateLimitMax         *int           `json:"rate_limit_max,omitzero"`
	RateLimitWindowSecs  *int           `json:"rate_limit_window_secs,omitzero"`
	DebounceWindowSecs   *int           `json:"debounce_window_secs,omitzero"`
	BatchWindowSecs      *int           `json:"batch_window_secs,omitzero"`
	BatchMaxSize         *int           `json:"batch_max_size,omitzero"`
}

// DescribedSchedule is one schedule that the code declares for a job or a workflow. Its name starts with "code:".
type DescribedSchedule struct {
	Name          string         `json:"name"`
	Cron          string         `json:"cron"`
	Timezone      string         `json:"timezone,omitempty"`
	OverlapPolicy string         `json:"overlap_policy,omitempty"`
	Payload       jsontext.Value `json:"payload,omitzero"`
}

// describeAnswer is the body of the answer.
type describeAnswer struct {
	Protocol    string              `json:"protocol"`
	SDK         string              `json:"sdk"`
	CodeVersion string              `json:"code_version"`
	URL         *string             `json:"url"`
	Workflows   []DescribedWorkflow `json:"workflows"`
	Jobs        []DescribedJob      `json:"jobs"`
}

// referenceSDK is the sdk of a description that names none.
const referenceSDK = "strait-go-reference@" + Version

// isDescribeCall reports whether the unsigned header marks a describe call.
func isDescribeCall(header http.Header) bool {
	return strings.EqualFold(strings.TrimSpace(header.Get(HeaderCall)), CallDescribe)
}

// checkCallKind refuses a describe call whose signed run id is not a dsc_ id, and any other call whose run id is.
func checkCallKind(header http.Header) *Refusal {
	describe := isDescribeCall(header)
	if describe == strings.HasPrefix(header.Get(headerRunID), DescribeRunPrefix) {
		return nil
	}
	if describe {
		return &Refusal{Refusal: RefusalInvalidCall, Message: "a describe call has a run id that starts with " + DescribeRunPrefix}
	}
	return &Refusal{Refusal: RefusalInvalidCall, Message: "a run id that starts with " + DescribeRunPrefix + " is only for a describe call"}
}

// describe answers a describe call whose signature passed.
func (h *Handler) describe(w http.ResponseWriter, body []byte) {
	var request struct {
		Type string `json:"type"`
	}
	if checkJSON(body) != nil || decode(body, &request) != nil || request.Type != CallDescribe {
		writeRefusal(w, &Refusal{Refusal: RefusalInvalidCall, Message: `the body of a describe call is {"type":"describe"}`})
		return
	}
	answer := h.description()
	out, err := encode(&answer)
	if err != nil {
		writeRefusal(w, &Refusal{Refusal: RefusalInvalidCall, Message: "the description could not be written"})
		return
	}
	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}

func (h *Handler) description() describeAnswer {
	answer := describeAnswer{
		Protocol: Version, SDK: referenceSDK, CodeVersion: h.codeVersion,
		Workflows: []DescribedWorkflow{}, Jobs: []DescribedJob{},
	}
	d := h.describeAs
	if d.SDK != "" {
		answer.SDK = d.SDK
	}
	if d.URL != "" {
		answer.URL = &d.URL
	}
	if d.Jobs != nil {
		answer.Jobs = d.Jobs
	}
	if d.Workflows != nil {
		answer.Workflows = d.Workflows
		return answer
	}
	slugs := make([]string, 0, len(h.workflows))
	for slug := range h.workflows {
		slugs = append(slugs, slug)
	}
	slices.Sort(slugs)
	for _, slug := range slugs {
		answer.Workflows = append(answer.Workflows, DescribedWorkflow{Slug: slug})
	}
	return answer
}

// cloneDescription copies a description, so a caller that changes its own after NewHandler changes nothing here.
func cloneDescription(d *Description) Description {
	if d == nil {
		return Description{}
	}
	out := Description{SDK: d.SDK, URL: d.URL}
	if d.Workflows != nil {
		out.Workflows = slices.Clone(d.Workflows)
	}
	if d.Jobs != nil {
		out.Jobs = slices.Clone(d.Jobs)
	}
	return out
}
