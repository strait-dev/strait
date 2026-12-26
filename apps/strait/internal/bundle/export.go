package bundle

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/publicid"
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

// MissingReferenceError reports a resource that points at a row the export does not have. Leaving the
// reference out would change what the resource does.
type MissingReferenceError struct {
	// Kind and Slug name the resource, and Field what points at the row, such as group_slug.
	Kind  string
	Slug  string
	Field string
	ID    string
}

func (e *MissingReferenceError) Error() string {
	return fmt.Sprintf("the %s of %s %q is %q, which is not in this export", e.Field, e.Kind, e.Slug, e.ID)
}

// ExportInput holds the project resources one export reads. Callers must load
// them for a single project; the bundle records no tenant boundary of its own. A job group or a
// sub-pipeline that a row points at has to be in JobGroups or Pipelines, and the workflow of a schedule in Workflows.
type ExportInput struct {
	ProjectID     string
	JobGroups     []domain.JobGroup
	Jobs          []domain.Job
	Pipelines     []domain.Pipeline
	Steps         map[string][]domain.PipelineStep
	Environments  []domain.Environment
	Subscriptions []domain.WebhookSubscription
	Workflows     []domain.Workflow
	Schedules     []domain.Schedule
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

// Export creates a Bundle from the resources in in. URLs have their query values
// and any password redacted, environment variable values and the texts of
// stage_notifications are replaced, and no secret of a job or subscription is
// copied.
func Export(in ExportInput) (*Bundle, error) {
	resources, err := Snapshot(in)
	if err != nil {
		return nil, err
	}
	for i := range resources.Jobs {
		resources.Jobs[i] = redactJob(resources.Jobs[i])
	}
	for i := range resources.Pipelines {
		resources.Pipelines[i] = redactPipeline(resources.Pipelines[i])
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
// URLs and stage_notifications in full, so that two subscriptions that differ only in a token stay apart. Use it in
// memory only: it may hold a secret.
func Snapshot(in ExportInput) (*Resources, error) {
	slugs := newSlugIndex(&in)
	environments, err := exportEnvironments(in.Environments, slugs)
	if err != nil {
		return nil, err
	}
	jobs, err := exportJobs(in.Jobs, slugs)
	if err != nil {
		return nil, err
	}
	pipelines, err := exportPipelines(in.Pipelines, in.Steps, slugs)
	if err != nil {
		return nil, err
	}
	workflows, err := exportWorkflows(in.Workflows, slugs)
	if err != nil {
		return nil, err
	}
	schedules, err := exportSchedules(in.Schedules, &in, slugs)
	if err != nil {
		return nil, err
	}
	return &Resources{
		Jobs:                 jobs,
		JobGroups:            exportJobGroups(in.JobGroups),
		Pipelines:            pipelines,
		Environments:         environments,
		WebhookSubscriptions: exportSubscriptions(in.Subscriptions),
		Workflows:            workflows,
		Schedules:            schedules,
	}, nil
}

// slugIndex turns the ids of one project into slugs.
type slugIndex struct {
	jobs, groups, pipelines, environments map[string]string
}

// newSlugIndex finds an environment among the environments themselves, or in EnvIDToSlug when the caller
// exports only some of them.
func newSlugIndex(in *ExportInput) slugIndex {
	environments := make(map[string]string, len(in.Environments)+len(in.EnvIDToSlug))
	maps.Copy(environments, in.EnvIDToSlug)
	for i := range in.Environments {
		environments[in.Environments[i].ID] = in.Environments[i].Slug
	}
	groups := make(map[string]string, len(in.JobGroups))
	for i := range in.JobGroups {
		groups[in.JobGroups[i].ID] = in.JobGroups[i].Slug
	}
	pipelines := make(map[string]string, len(in.Pipelines))
	for i := range in.Pipelines {
		pipelines[in.Pipelines[i].ID] = in.Pipelines[i].Slug
	}
	return slugIndex{jobs: in.JobIDToSlug, groups: groups, pipelines: pipelines, environments: environments}
}

// resolve returns the slug of id. No id is no slug; an id without a slug is a *MissingReferenceError.
func resolve(slugs map[string]string, id, kind, owner, field string) (string, error) {
	if id == "" {
		return "", nil
	}
	if slug := slugs[id]; slug != "" {
		return slug, nil
	}
	return "", &MissingReferenceError{Kind: kind, Slug: owner, Field: field, ID: id}
}

const (
	fieldEnvironmentSlug = "environment_slug"
	fieldGroupSlug       = "group_slug"
	fieldSubPipelineSlug = "sub_pipeline_slug"
)

func exportJobs(jobs []domain.Job, slugs slugIndex) ([]JobSpec, error) {
	specs := make([]JobSpec, len(jobs))
	for i := range jobs {
		job := &jobs[i]
		specs[i] = exportJob(job)
		var err error
		specs[i].EnvironmentSlug, err = resolve(slugs.environments, job.EnvironmentID, KindJob, job.Slug, fieldEnvironmentSlug)
		if err != nil {
			return nil, err
		}
		specs[i].GroupSlug, err = resolve(slugs.groups, job.GroupID, KindJob, job.Slug, fieldGroupSlug)
		if err != nil {
			return nil, err
		}
	}
	return specs, nil
}

// exportJob copies the settings of a job that need no other row.
func exportJob(j *domain.Job) JobSpec {
	return JobSpec{
		Slug:                     j.Slug,
		Name:                     j.Name,
		Description:              j.Description,
		Enabled:                  new(j.Enabled),
		ExecutionMode:            string(j.ExecutionMode),
		QueueName:                j.Queue,
		EndpointURL:              j.EndpointURL,
		FallbackEndpointURL:      j.FallbackEndpointURL,
		WebhookURL:               j.WebhookURL,
		HasEndpointSigningSecret: j.EndpointSigningSecret != "",
		HasWebhookSecret:         j.WebhookSecret != "",
		Timezone:                 j.Timezone,
		ExecutionWindowCron:      j.ExecutionWindowCron,
		PayloadSchema:            JSONValue(j.PayloadSchema),
		ResultSchema:             JSONValue(j.ResultSchema),
		Tags:                     j.Tags,
		DefaultRunMetadata:       j.DefaultRunMetadata,
		MaxAttempts:              j.MaxAttempts,
		TimeoutSecs:              j.TimeoutSecs,
		RunTimeoutSecs:           j.RunTimeoutSecs,
		RunTTLSecs:               j.RunTTLSecs,
		RetryStrategy:            j.RetryStrategy,
		RetryDelaysSecs:          slices.Clone(j.RetryDelaysSecs),
		RetryPolicy:              exportRetryPolicy(j.RetryPolicy),
		RetryPriorityBoost:       new(j.RetryPriorityBoost),
		PoisonPillThreshold:      j.PoisonPillThreshold,
		MaxConcurrency:           j.MaxConcurrency,
		MaxConcurrencyPerKey:     j.MaxConcurrencyPerKey,
		RateLimitMax:             j.RateLimitMax,
		RateLimitWindowSecs:      j.RateLimitWindowSecs,
		DedupWindowSecs:          j.DedupWindowSecs,
		DebounceWindowSecs:       j.DebounceWindowSecs,
		BatchWindowSecs:          j.BatchWindowSecs,
		BatchMaxSize:             j.BatchMaxSize,
		VersionPolicy:            string(j.VersionPolicy),
	}
}

func exportRetryPolicy(p *domain.RetryPolicy) *RetryPolicySpec {
	if p == nil {
		return nil
	}
	spec := &RetryPolicySpec{
		Backoff:          string(p.Backoff),
		InitialDelaySecs: p.InitialDelaySecs,
		MaxDelaySecs:     p.MaxDelaySecs,
		DelaysSecs:       slices.Clone(p.DelaysSecs),
		JitterPct:        p.JitterPct,
		GiveUpAfterSecs:  p.GiveUpAfterSecs,
		WindowCron:       p.WindowCron,
		WindowTimezone:   p.WindowTimezone,
	}
	for _, reason := range p.RetryOn {
		spec.RetryOn = append(spec.RetryOn, string(reason))
	}
	return spec
}

// Policy returns the retry policy the spec describes.
func (s *RetryPolicySpec) Policy() domain.RetryPolicy {
	policy := domain.RetryPolicy{
		Backoff:          domain.RetryBackoffPolicy(s.Backoff),
		InitialDelaySecs: s.InitialDelaySecs,
		MaxDelaySecs:     s.MaxDelaySecs,
		DelaysSecs:       slices.Clone(s.DelaysSecs),
		JitterPct:        s.JitterPct,
		GiveUpAfterSecs:  s.GiveUpAfterSecs,
		WindowCron:       s.WindowCron,
		WindowTimezone:   s.WindowTimezone,
	}
	for _, reason := range s.RetryOn {
		policy.RetryOn = append(policy.RetryOn, domain.FailureReason(reason))
	}
	return policy
}

func exportJobGroups(groups []domain.JobGroup) []JobGroupSpec {
	specs := make([]JobGroupSpec, len(groups))
	for i := range groups {
		specs[i] = JobGroupSpec{Slug: groups[i].Slug, Name: groups[i].Name, Description: groups[i].Description}
	}
	return specs
}

func exportPipelines(pipelines []domain.Pipeline, steps map[string][]domain.PipelineStep, slugs slugIndex) ([]PipelineSpec, error) {
	specs := make([]PipelineSpec, len(pipelines))
	for at := range pipelines {
		p := &pipelines[at]
		environment, err := resolve(slugs.environments, p.EnvironmentID, KindPipeline, p.Slug, fieldEnvironmentSlug)
		if err != nil {
			return nil, err
		}
		specs[at] = PipelineSpec{
			Slug:              p.Slug,
			Name:              p.Name,
			Description:       p.Description,
			EnvironmentSlug:   environment,
			Enabled:           new(p.Enabled),
			Tags:              p.Tags,
			TimeoutSecs:       p.TimeoutSecs,
			MaxConcurrentRuns: p.MaxConcurrentRuns,
			MaxParallelSteps:  p.MaxParallelSteps,
			UndoOnFailure:     p.UndoOnFailure,
			VersionPolicy:     string(p.VersionPolicy),
		}
		pipelineSteps := steps[p.ID]
		if len(pipelineSteps) == 0 {
			continue
		}
		specs[at].Steps = make([]PipelineStepSpec, len(pipelineSteps))
		for i := range pipelineSteps {
			if specs[at].Steps[i], err = exportStep(p.Slug, &pipelineSteps[i], slugs); err != nil {
				return nil, err
			}
		}
	}
	return specs, nil
}

// exportStep names the jobs and the sub-pipeline of a step by slug instead of by id.
func exportStep(pipelineSlug string, s *domain.PipelineStep, slugs slugIndex) (PipelineStepSpec, error) {
	for _, jobID := range []string{s.JobID, s.CompensationJobID} {
		if jobID != "" && slugs.jobs[jobID] == "" {
			return PipelineStepSpec{}, &MissingJobSlugError{PipelineSlug: pipelineSlug, StepRef: s.StepRef, JobID: jobID}
		}
	}
	subPipeline, err := resolve(slugs.pipelines, s.SubPipelineID, KindPipeline, pipelineSlug, joinPath(joinPath("steps", s.StepRef), fieldSubPipelineSlug))
	if err != nil {
		return PipelineStepSpec{}, err
	}
	return PipelineStepSpec{
		StepRef:                   s.StepRef,
		StepType:                  string(s.StepType),
		DependsOn:                 slices.Clone(s.DependsOn),
		Condition:                 JSONValue(s.Condition),
		OnFailure:                 string(s.OnFailure),
		Payload:                   JSONValue(s.Payload),
		OutputTransform:           s.OutputTransform,
		JobSlug:                   slugs.jobs[s.JobID],
		SubPipelineSlug:           subPipeline,
		MaxNestingDepth:           s.MaxNestingDepth,
		ApprovalTimeoutSecs:       s.ApprovalTimeoutSecs,
		ApprovalApprovers:         lo.Map(s.ApprovalApprovers, func(entry string, _ int) string { return publicid.Approver(entry) }),
		EventKey:                  s.EventKey,
		EventTimeoutSecs:          s.EventTimeoutSecs,
		EventNotifyURL:            s.EventNotifyURL,
		EventFilterExpr:           JSONValue(s.EventFilterExpr),
		EventEmitKey:              s.EventEmitKey,
		SleepDurationSecs:         s.SleepDurationSecs,
		RetryMaxAttempts:          s.RetryMaxAttempts,
		RetryBackoff:              string(s.RetryBackoff),
		RetryInitialDelaySecs:     s.RetryInitialDelaySecs,
		RetryMaxDelaySecs:         s.RetryMaxDelaySecs,
		TimeoutSecsOverride:       s.TimeoutSecsOverride,
		ExpectedDurationSecs:      s.ExpectedDurationSecs,
		ConcurrencyKey:            s.ConcurrencyKey,
		ResourceClass:             s.ResourceClass,
		CostGateThresholdMicrousd: s.CostGateThresholdMicrousd,
		CostGateTimeoutSecs:       s.CostGateTimeoutSecs,
		CostGateDefaultAction:     s.CostGateDefaultAction,
		StageNotifications:        JSONValue(s.StageNotifications),
		CompensationJobSlug:       slugs.jobs[s.CompensationJobID],
		CompensationTimeoutSecs:   s.CompensationTimeoutSecs,
	}, nil
}

func exportEnvironments(environments []domain.Environment, slugs slugIndex) ([]EnvironmentSpec, error) {
	specs := make([]EnvironmentSpec, 0, len(environments))
	for i := range environments {
		e := &environments[i]
		spec := EnvironmentSpec{
			Name:       e.Name,
			Slug:       e.Slug,
			IsStandard: e.IsStandard,
		}
		if e.ParentID != "" {
			spec.ParentSlug = slugs.environments[e.ParentID]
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

// exportSubscriptions keeps one subscription for each URL, because a bundle names it by URL: the active
// one, of which a project has at most one, or else the first of the list. The signing secret is never
// copied.
func exportSubscriptions(subs []domain.WebhookSubscription) []WebhookSubscriptionSpec {
	if len(subs) == 0 {
		return nil
	}
	specs := make([]WebhookSubscriptionSpec, 0, len(subs))
	kept := make(map[string]int, len(subs))
	for i := range subs {
		sub := &subs[i]
		spec := WebhookSubscriptionSpec{
			URL: sub.WebhookURL, Events: slices.Clone(sub.EventTypes), Kinds: slices.Clone(sub.Kinds), TopLevelOnly: sub.TopLevelOnly,
			Enabled: new(sub.Active),
		}
		at, seen := kept[sub.WebhookURL]
		switch {
		case !seen:
			kept[sub.WebhookURL] = len(specs)
			specs = append(specs, spec)
		case sub.Active && !specs[at].IsEnabled():
			specs[at] = spec
		}
	}
	return specs
}

// exportWorkflows records the code version new runs start on. An archived workflow takes no runs and
// is left out.
func exportWorkflows(workflows []domain.Workflow, slugs slugIndex) ([]WorkflowSpec, error) {
	var specs []WorkflowSpec
	for i := range workflows {
		w := &workflows[i]
		if w.ArchivedAt != nil {
			continue
		}
		environment, err := resolve(slugs.environments, w.EnvironmentID, KindWorkflow, w.Slug, fieldEnvironmentSlug)
		if err != nil {
			return nil, err
		}
		specs = append(specs, WorkflowSpec{Slug: w.Slug, EnvironmentSlug: environment, CodeVersion: w.Current.CodeVersion})
	}
	return specs, nil
}
