package bundle

import (
	"cmp"
	"fmt"
	"time"

	"strait/internal/domain"
)

// MissingJobSlugError reports a pipeline step whose job has no slug in the
// export, so the bundle could not name the job the step runs. Export fails
// with it instead of writing a step with an empty job slug.
type MissingJobSlugError struct {
	PipelineSlug string
	StepRef      string
	JobID        string
}

func (e *MissingJobSlugError) Error() string {
	return fmt.Sprintf("pipeline %q step %q points at job %q, which has no slug in this export", e.PipelineSlug, e.StepRef, e.JobID)
}

// MissingEnvironmentSlugError reports an environment whose parent is not in the export. Leaving the
// parent out would lose the variables the environment inherits.
type MissingEnvironmentSlugError struct {
	EnvironmentSlug string
	ParentID        string
}

func (e *MissingEnvironmentSlugError) Error() string {
	return fmt.Sprintf("environment %q has the parent %q, which is not in this export", e.EnvironmentSlug, e.ParentID)
}

// UnsupportedStepError reports a pipeline step of a type a bundle cannot hold yet. Written without
// its type, the step would come back as a job step with no job.
type UnsupportedStepError struct {
	PipelineSlug string
	StepRef      string
	StepType     domain.PipelineStepType
}

func (e *UnsupportedStepError) Error() string {
	return fmt.Sprintf("pipeline %q step %q has the type %q, which a bundle of version %s cannot hold", e.PipelineSlug, e.StepRef, e.StepType, Version)
}

// ExportInput holds the project resources one export reads. Callers must load
// them for a single project; the bundle records no tenant boundary of its own.
type ExportInput struct {
	ProjectID     string
	Jobs          []domain.Job
	Pipelines     []domain.Pipeline
	Steps         map[string][]domain.PipelineStep
	Environments  []domain.Environment
	Subscriptions []domain.WebhookSubscription
	Workflows     []domain.Workflow
	JobIDToSlug   map[string]string
	EnvIDToSlug   map[string]string
}

// ExportBundle creates a Bundle from project resources. It returns a
// *MissingJobSlugError when a pipeline step names a job that has no slug.
func ExportBundle(
	projectID string,
	jobs []domain.Job,
	pipelines []domain.Pipeline,
	steps map[string][]domain.PipelineStep,
	environments []domain.Environment,
	jobIDToSlug map[string]string,
	envIDToSlug map[string]string,
) (*Bundle, error) {
	return Export(ExportInput{
		ProjectID:    projectID,
		Jobs:         jobs,
		Pipelines:    pipelines,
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
	resources, err := Snapshot(in)
	if err != nil {
		return nil, err
	}
	for i := range resources.Jobs {
		resources.Jobs[i].WebhookURL = RedactWebhookURL(resources.Jobs[i].WebhookURL)
	}
	for i := range resources.WebhookSubscriptions {
		resources.WebhookSubscriptions[i].URL = RedactWebhookURL(resources.WebhookSubscriptions[i].URL)
	}
	return &Bundle{
		Version:         Version,
		ExportedAt:      time.Now().UTC(),
		SourceProjectID: in.ProjectID,
		Resources:       *resources,
	}, nil
}

// Snapshot returns the resources of one export as Diff compares them with a bundle. It is Export with the
// webhook URLs in full, so that two subscriptions that differ only in a token stay apart. Use it in
// memory only: it may hold a secret.
func Snapshot(in ExportInput) (*Resources, error) {
	pipelines, err := exportPipelines(in.Pipelines, in.Steps, in.JobIDToSlug)
	if err != nil {
		return nil, err
	}
	environments, err := exportEnvironments(in.Environments, in.EnvIDToSlug)
	if err != nil {
		return nil, err
	}
	return &Resources{
		Jobs:                 exportJobs(in.Jobs, in.EnvIDToSlug),
		Pipelines:            pipelines,
		Environments:         environments,
		WebhookSubscriptions: exportSubscriptions(in.Subscriptions),
		Workflows:            exportWorkflows(in.Workflows, in.EnvIDToSlug),
	}, nil
}

func exportJobs(jobs []domain.Job, envIDToSlug map[string]string) []JobSpec {
	specs := make([]JobSpec, 0, len(jobs))
	for i := range jobs {
		j := &jobs[i]
		spec := JobSpec{
			Slug:                j.Slug,
			Name:                j.Name,
			Description:         j.Description,
			EndpointURL:         j.EndpointURL,
			FallbackEndpointURL: j.FallbackEndpointURL,
			MaxAttempts:         j.MaxAttempts,
			TimeoutSecs:         j.TimeoutSecs,
			MaxConcurrency:      j.MaxConcurrency,
			Cron:                j.Cron,
			Timezone:            j.Timezone,
			ExecutionMode:       string(j.ExecutionMode),
			QueueName:           j.Queue,
			PayloadSchema:       JSONValue(j.PayloadSchema),
			Tags:                j.Tags,
			RetryStrategy:       j.RetryStrategy,
			Enabled:             new(j.Enabled),
			// The webhook secret is never copied.
			WebhookURL: j.WebhookURL,
		}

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

func exportPipelines(pipelines []domain.Pipeline, steps map[string][]domain.PipelineStep, jobIDToSlug map[string]string) ([]PipelineSpec, error) {
	specs := make([]PipelineSpec, 0, len(pipelines))
	for at := range pipelines {
		w := &pipelines[at]
		spec := PipelineSpec{
			Slug:              w.Slug,
			Name:              w.Name,
			Description:       w.Description,
			Enabled:           new(w.Enabled),
			Cron:              w.Cron,
			CronTimezone:      w.CronTimezone,
			MaxConcurrentRuns: w.MaxConcurrentRuns,
		}

		if pipelineSteps := steps[w.ID]; len(pipelineSteps) > 0 {
			spec.Steps = make([]PipelineStepSpec, len(pipelineSteps))
			for i := range pipelineSteps {
				step, err := exportStep(w.Slug, &pipelineSteps[i], jobIDToSlug)
				if err != nil {
					return nil, err
				}
				spec.Steps[i] = step
			}
		}

		specs = append(specs, spec)
	}
	return specs, nil
}

// exportStep names the job of a step by its slug instead of its id.
func exportStep(pipelineSlug string, s *domain.PipelineStep, jobIDToSlug map[string]string) (PipelineStepSpec, error) {
	if s.StepType.OrJob() != domain.PipelineStepTypeJob {
		return PipelineStepSpec{}, &UnsupportedStepError{PipelineSlug: pipelineSlug, StepRef: s.StepRef, StepType: s.StepType}
	}
	spec := PipelineStepSpec{
		StepRef:   s.StepRef,
		DependsOn: s.DependsOn,
		Condition: string(s.Condition),
		OnFailure: string(s.OnFailure),
	}
	if s.JobID == "" {
		return spec, nil
	}
	spec.JobSlug = jobIDToSlug[s.JobID]
	if spec.JobSlug == "" {
		return PipelineStepSpec{}, &MissingJobSlugError{PipelineSlug: pipelineSlug, StepRef: s.StepRef, JobID: s.JobID}
	}
	return spec, nil
}

// exportEnvironments finds the slug of a parent among the environments themselves, or in
// envIDToSlug when the caller exports only some of them.
func exportEnvironments(environments []domain.Environment, envIDToSlug map[string]string) ([]EnvironmentSpec, error) {
	slugs := make(map[string]string, len(environments))
	for i := range environments {
		if environments[i].ID != "" {
			slugs[environments[i].ID] = environments[i].Slug
		}
	}
	specs := make([]EnvironmentSpec, 0, len(environments))
	for i := range environments {
		e := &environments[i]
		spec := EnvironmentSpec{
			Name:       e.Name,
			Slug:       e.Slug,
			IsStandard: e.IsStandard,
		}
		if e.ParentID != "" {
			spec.ParentSlug = cmp.Or(slugs[e.ParentID], envIDToSlug[e.ParentID])
			if spec.ParentSlug == "" {
				return nil, &MissingEnvironmentSlugError{EnvironmentSlug: e.Slug, ParentID: e.ParentID}
			}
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
	return specs, nil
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
			URL:    sub.WebhookURL,
			Events: append([]string(nil), sub.EventTypes...),
		})
	}
	if len(specs) == 0 {
		return nil
	}
	return specs
}

// exportWorkflows records the code version new runs start on. An archived workflow takes no runs and
// is left out.
func exportWorkflows(workflows []domain.Workflow, envIDToSlug map[string]string) []WorkflowSpec {
	var specs []WorkflowSpec
	for i := range workflows {
		w := &workflows[i]
		if w.ArchivedAt != nil {
			continue
		}
		specs = append(specs, WorkflowSpec{
			Slug:            w.Slug,
			EnvironmentSlug: envIDToSlug[w.EnvironmentID],
			CodeVersion:     w.Current.CodeVersion,
		})
	}
	return specs
}
