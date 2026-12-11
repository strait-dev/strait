package bundle

import (
	"fmt"
	"time"

	"strait/internal/domain"
)

// MissingJobSlugError reports a pipeline step whose job has no slug in the
// export, so the bundle could not name the job the step runs. Export fails
// with it instead of writing a step with an empty job slug.
type MissingJobSlugError struct {
	WorkflowSlug string
	StepRef      string
	JobID        string
}

func (e *MissingJobSlugError) Error() string {
	return fmt.Sprintf("pipeline %q step %q points at job %q, which has no slug in this export", e.WorkflowSlug, e.StepRef, e.JobID)
}

// ExportInput holds the project resources one export reads. Callers must load
// them for a single project; the bundle records no tenant boundary of its own.
type ExportInput struct {
	ProjectID     string
	Jobs          []domain.Job
	Workflows     []domain.Workflow
	Steps         map[string][]domain.WorkflowStep
	Environments  []domain.Environment
	Subscriptions []domain.WebhookSubscription
	JobIDToSlug   map[string]string
	EnvIDToSlug   map[string]string
}

// ExportBundle creates a Bundle from project resources. It returns a
// *MissingJobSlugError when a pipeline step names a job that has no slug.
func ExportBundle(
	projectID string,
	jobs []domain.Job,
	workflows []domain.Workflow,
	steps map[string][]domain.WorkflowStep,
	environments []domain.Environment,
	jobIDToSlug map[string]string,
	envIDToSlug map[string]string,
) (*Bundle, error) {
	return Export(ExportInput{
		ProjectID:    projectID,
		Jobs:         jobs,
		Workflows:    workflows,
		Steps:        steps,
		Environments: environments,
		JobIDToSlug:  jobIDToSlug,
		EnvIDToSlug:  envIDToSlug,
	})
}

// Export creates a Bundle from the resources in in. Webhook URLs have their
// query values and any password redacted, environment variable values are
// replaced, and no secret of a job or subscription is copied.
func Export(in ExportInput) (*Bundle, error) {
	b := &Bundle{
		Version:         Version,
		ExportedAt:      time.Now().UTC(),
		SourceProjectID: in.ProjectID,
	}

	workflows, err := exportWorkflows(in.Workflows, in.Steps, in.JobIDToSlug)
	if err != nil {
		return nil, err
	}
	b.Resources.Jobs = exportJobs(in.Jobs, in.EnvIDToSlug)
	b.Resources.Workflows = workflows
	b.Resources.Environments = exportEnvironments(in.Environments)
	b.Resources.WebhookSubscriptions = exportSubscriptions(in.Subscriptions)

	return b, nil
}

func exportJobs(jobs []domain.Job, envIDToSlug map[string]string) []JobSpec {
	specs := make([]JobSpec, 0, len(jobs))
	for i := range jobs {
		j := &jobs[i]
		spec := JobSpec{
			Slug:                      j.Slug,
			Name:                      j.Name,
			Description:               j.Description,
			EndpointURL:               j.EndpointURL,
			FallbackEndpointURL:       j.FallbackEndpointURL,
			MaxAttempts:               j.MaxAttempts,
			TimeoutSecs:               j.TimeoutSecs,
			MaxConcurrency:            j.MaxConcurrency,
			Cron:                      j.Cron,
			Timezone:                  j.Timezone,
			PayloadSchema:             j.PayloadSchema,
			Tags:                      j.Tags,
			RetryStrategy:             j.RetryStrategy,
			Enabled:                   j.Enabled,
			OnCompleteTriggerWorkflow: j.OnCompleteTriggerWorkflow,
		}

		// The webhook secret is never copied; a secret carried in the URL
		// itself is redacted.
		spec.WebhookURL = RedactWebhookURL(j.WebhookURL)

		// Resolve environment ID to slug.
		if j.EnvironmentID != "" {
			if slug, ok := envIDToSlug[j.EnvironmentID]; ok {
				spec.EnvironmentSlug = slug
			}
		}

		specs = append(specs, spec)
	}
	return specs
}

func exportWorkflows(workflows []domain.Workflow, steps map[string][]domain.WorkflowStep, jobIDToSlug map[string]string) ([]WorkflowSpec, error) {
	specs := make([]WorkflowSpec, 0, len(workflows))
	for at := range workflows {
		w := &workflows[at]
		spec := WorkflowSpec{
			Slug:              w.Slug,
			Name:              w.Name,
			Description:       w.Description,
			MaxConcurrentRuns: w.MaxConcurrentRuns,
		}

		// Export steps with job slugs instead of IDs.
		if wfSteps, ok := steps[w.ID]; ok {
			for i := range wfSteps {
				s := &wfSteps[i]
				stepSpec := WorkflowStepSpec{
					StepRef:   s.StepRef,
					DependsOn: s.DependsOn,
					Condition: string(s.Condition),
					OnFailure: string(s.OnFailure),
				}
				if s.JobID != "" {
					slug := jobIDToSlug[s.JobID]
					if slug == "" {
						return nil, &MissingJobSlugError{WorkflowSlug: w.Slug, StepRef: s.StepRef, JobID: s.JobID}
					}
					stepSpec.JobSlug = slug
				}
				spec.Steps = append(spec.Steps, stepSpec)
			}
		}

		specs = append(specs, spec)
	}
	return specs, nil
}

func exportEnvironments(environments []domain.Environment) []EnvironmentSpec {
	specs := make([]EnvironmentSpec, 0, len(environments))
	for i := range environments {
		e := &environments[i]
		spec := EnvironmentSpec{
			Name:       e.Name,
			Slug:       e.Slug,
			IsStandard: e.IsStandard,
		}

		// Only the names travel: a read of an environment carries no values.
		if len(e.VariableKeys) > 0 {
			redacted := make(map[string]string, len(e.VariableKeys))
			for _, name := range e.VariableKeys {
				redacted[name] = RedactedPlaceholder
			}
			spec.Variables = redacted
		}

		specs = append(specs, spec)
	}
	return specs
}

// exportSubscriptions exports active subscriptions by URL and event types. An
// inactive subscription is left out so an import cannot switch it back on, and
// the signing secret is never copied.
func exportSubscriptions(subs []domain.WebhookSubscription) []WebhookSubscriptionSpec {
	specs := make([]WebhookSubscriptionSpec, 0, len(subs))
	for i := range subs {
		sub := &subs[i]
		if !sub.Active {
			continue
		}
		specs = append(specs, WebhookSubscriptionSpec{
			URL:    RedactWebhookURL(sub.WebhookURL),
			Events: append([]string(nil), sub.EventTypes...),
		})
	}
	if len(specs) == 0 {
		return nil
	}
	return specs
}
