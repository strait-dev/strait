package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/bundle"
	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/publicid"
	"strait/internal/record"
	"strait/internal/store"
)

// resourceName is how a bundle names a resource.
type resourceName struct{ kind, slug string }

// bundleApply is one apply inside its transaction, which holds the project's configuration lock.
type bundleApply struct {
	s       *Server
	scope   store.ProjectScope
	current *store.ProjectConfig
	// ids holds the id of each resource that another one can name. Each create adds one.
	ids     map[resourceName]string
	applied []AppliedResource
	entries []*domain.AuditEvent
	// changedJobs lost their cached copy at the commit, and newJobs had none.
	changedJobs, newJobs []*domain.Job
}

// applyBundle makes the project what the bundle says, all or nothing, when that is still what seen, the
// checksum of a check, names.
func (s *Server) applyBundle(ctx context.Context, scope store.ProjectScope, desired *bundle.Bundle, seen string) (*BundleResult, error) {
	return s.writeBundle(ctx, scope, desired, func(diff []bundle.DiffEntry) error {
		return s.requireBundleAsSeen(scope, diff, seen)
	})
}

// writeBundle makes the project what the bundle says, all or nothing. The bundle passed Check with its defaults
// filled in, and the caller has the permissions of every kind in it. accept can refuse the diff before the first
// write.
//
// It runs in the caller's transaction or in one of its own, and follows specs/bundle-apply: the configuration
// lock comes before any other lock, and the project is read after it. A caller that already has a
// transaction has taken no lock of a limit, a tree or a row of the project's configuration in it.
func (s *Server) writeBundle(
	ctx context.Context, scope store.ProjectScope, desired *bundle.Bundle, accept func(diff []bundle.DiffEntry) error,
) (*BundleResult, error) {
	result := &BundleResult{}
	err := s.inSavepoint(ctx, nil, func(ctx context.Context, _ store.DBTX) error {
		if err := s.projectConfigStore().LockProjectConfig(ctx, scope); err != nil {
			return internalError("failed to lock the project configuration", err)
		}
		config, diff, err := s.diffBundle(ctx, scope, desired)
		if err != nil {
			return err
		}
		if err := accept(diff); err != nil {
			return err
		}
		checksum, err := s.bundleChecksum(scope, diff)
		if err != nil {
			return err
		}
		apply := newBundleApply(s, scope, config)
		if err := apply.requireSecretsPermission(ctx, diff); err != nil {
			return err
		}
		if err := s.requireSchedulePermissions(ctx, diff); err != nil {
			return err
		}
		if err := apply.writeAll(ctx, diff); err != nil {
			return err
		}
		*result = BundleResult{ImportResult: bundle.NewImportResult(diff, nil), Checksum: checksum, Applied: apply.applied}
		return apply.finish(ctx, result)
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// requireBundleAsSeen refuses an apply that would not do what the caller saw in the check.
func (s *Server) requireBundleAsSeen(scope store.ProjectScope, diff []bundle.DiffEntry, seen string) error {
	key, err := s.bundleChecksumKey()
	if err != nil {
		return err
	}
	changed, err := bundle.Stale(key, scope.ProjectID(), seen, diff)
	if err != nil {
		return internalError("failed to compare the bundle", err)
	}
	if len(changed) == 0 {
		return nil
	}
	return &typedAPIError{status: http.StatusConflict, apiError: APIError{
		Code:    ErrorCodeConflict,
		Message: "the project or the bundle changed since the check: nothing was written, check the bundle again",
		Details: lo.Map(changed, func(at, _ int) string { return diff[at].ResourceType + " " + diff[at].Slug }),
	}}
}

func newBundleApply(s *Server, scope store.ProjectScope, config *store.ProjectConfig) *bundleApply {
	ids := make(map[resourceName]string, len(config.Environments)+len(config.JobGroups)+len(config.Jobs)+len(config.Pipelines))
	for i := range config.Environments {
		ids[resourceName{bundle.KindEnvironment, config.Environments[i].Slug}] = config.Environments[i].ID
	}
	for i := range config.JobGroups {
		ids[resourceName{bundle.KindJobGroup, config.JobGroups[i].Slug}] = config.JobGroups[i].ID
	}
	for i := range config.Jobs {
		ids[resourceName{bundle.KindJob, config.Jobs[i].Slug}] = config.Jobs[i].ID
	}
	for i := range config.Pipelines {
		ids[resourceName{bundle.KindPipeline, config.Pipelines[i].Slug}] = config.Pipelines[i].ID
	}
	environments := lo.SliceToMap(config.Environments, func(env domain.Environment) (id, slug string) { return env.ID, env.Slug })
	for i := range config.Workflows {
		w := &config.Workflows[i]
		ids[resourceName{bundle.KindWorkflow, workflowName(environments[w.EnvironmentID], w.Slug)}] = w.ID
	}
	return &bundleApply{s: s, scope: scope, current: config, ids: ids}
}

// requireSecretsPermission refuses, before the first write, the changes that need secrets:write as they do on
// the routes of one resource: the value of a variable, and where a job that has secrets sends them.
func (a *bundleApply) requireSecretsPermission(ctx context.Context, diff []bundle.DiffEntry) error {
	jobs := lo.KeyBy(a.current.Jobs, func(job domain.Job) string { return job.Slug })
	for i := range diff {
		entry := &diff[i]
		if entry.Action == bundle.DiffSkip {
			continue
		}
		if spec, ok := bundle.Desired[bundle.EnvironmentSpec](entry); ok && len(givenVariables(spec)) > 0 {
			if err := a.s.requireEnvironmentVariableWrite(ctx); err != nil {
				return err
			}
		}
		spec, ok := bundle.Desired[bundle.JobSpec](entry)
		if !ok || entry.Action != bundle.DiffUpdate {
			continue
		}
		job := jobs[spec.Slug]
		if err := a.s.requireSecretsWriteToEdit(ctx, &job, addressIn(&job, spec, entry.Fields)); err != nil {
			return err
		}
	}
	return nil
}

// addressIn is where the calls of job go once the update of spec is applied.
func addressIn(job *domain.Job, spec *bundle.JobSpec, fields []string) jobAddress {
	next := addressOf(job)
	next.endpointURL, next.fallbackURL = spec.EndpointURL, spec.FallbackEndpointURL
	if slices.Contains(fields, "environment_slug") {
		// The environment may not exist yet. Its slug differs from every id, so it stands for the move.
		next.environmentID = spec.EnvironmentSlug
	}
	if slices.Contains(fields, "dispatch_mode") {
		next.workerMode = spec.ExecutionMode == string(domain.ExecutionModeWorker)
	}
	return next
}

// writeAll writes each change of the diff, in its order. A refused one does not stop the others, so that the
// answer names them all; the error then takes everything back.
func (a *bundleApply) writeAll(ctx context.Context, diff []bundle.DiffEntry) error {
	var failures []bundle.ImportFailure
	var first errorAnswer
	for i := range diff {
		entry := &diff[i]
		if entry.Action == bundle.DiffSkip {
			continue
		}
		// The savepoint keeps the transaction usable after a statement the database refuses.
		err := a.s.inSavepoint(ctx, nil, func(ctx context.Context, _ store.DBTX) error { return a.write(ctx, entry) })
		if err == nil {
			continue
		}
		answer := answerOf(err)
		if answer.status >= http.StatusInternalServerError {
			return err
		}
		answer.log(ctx, "apply bundle", "resource_type", entry.ResourceType, "bundle_path", entry.Path)
		if len(failures) == 0 {
			first = answer
		}
		failures = append(failures, bundle.ImportFailure{Index: i, Err: errors.New(answerText(answer))})
	}
	if len(failures) == 0 {
		return nil
	}
	body := first.body
	body.Message = fmt.Sprintf("nothing was applied: %d of %d resources were refused", len(failures), len(diff))
	body.Details = bundle.NewImportResult(diff, failures).Errors
	status := first.status
	if status == http.StatusNotFound {
		// A resource was not found, not the route.
		status, body.Code = http.StatusBadRequest, ErrorCodeBadRequest
	}
	return &typedAPIError{status: status, apiError: body, headers: first.headers}
}

func answerText(answer errorAnswer) string {
	if len(answer.body.Details) == 0 {
		return answer.body.Message
	}
	return answer.body.Message + " (" + strings.Join(answer.body.Details, "; ") + ")"
}

// finish records an applied bundle: one entry of the Record for each change, one event, and what other nodes
// cached. It comes last, because the Record's chain stays locked from here to the commit.
func (a *bundleApply) finish(ctx context.Context, result *BundleResult) error {
	if len(a.applied) == 0 {
		return nil
	}
	tx, ok := store.TxFromContext(ctx)
	if !ok {
		return internalError("failed to announce the bundle", events.ErrNoTransaction)
	}
	projectID := a.scope.ProjectID()
	err := events.Publish(ctx, tx, events.Event{
		ProjectID: projectID, Topic: domain.BundleAppliedTopic,
		AggregateType: domain.AggregateProjectConfig, AggregateID: projectID,
		Payload: domain.BundleApplied{
			Created: result.Created, Updated: result.Updated, Skipped: result.Skipped,
			ActorType: actorTypeFromContext(ctx), ActorID: actorFromContext(ctx),
		},
	})
	if err != nil {
		return internalError("failed to announce the bundle", err)
	}
	if err := record.Append(ctx, a.s.auditStore(), a.entries...); err != nil {
		return internalError("failed to record the bundle", err)
	}
	store.AfterCommit(ctx, func(ctx context.Context) {
		for _, job := range a.changedJobs {
			a.s.invalidateWorkerJobCache(ctx, job.ID, job.CacheVersion)
		}
		for _, job := range slices.Concat(a.newJobs, a.changedJobs) {
			a.s.enqueueJobMetadata(job)
		}
	})
	return nil
}

// wrote notes one written resource and its entry of the Record. An entry that cannot be made fails the apply.
func (a *bundleApply) wrote(ctx context.Context, entry *bundle.DiffEntry, id, action string, details map[string]any) error {
	if entry.Action == bundle.DiffUpdate {
		details[fieldChangedFields] = entry.Fields
	}
	recorded, err := a.s.buildAuditEvent(ctx, action, entry.ResourceType, id, details)
	if err == nil && recorded == nil {
		err = errors.New("audit event was not built")
	}
	if err != nil {
		return internalError("failed to record the bundle", err)
	}
	a.entries = append(a.entries, recorded)
	a.applied = append(a.applied, AppliedResource{ResourceType: entry.ResourceType, ID: id, Slug: entry.Slug, Action: entry.Action})
	return nil
}

func (a *bundleApply) write(ctx context.Context, entry *bundle.DiffEntry) error {
	switch entry.ResourceType {
	case bundle.KindEnvironment:
		return writeAs(ctx, entry, a.createEnvironment, a.updateEnvironment)
	case bundle.KindJobGroup:
		return writeAs(ctx, entry, a.createJobGroup, a.updateJobGroup)
	case bundle.KindJob:
		return writeAs(ctx, entry, a.createJob, a.updateJob)
	case bundle.KindPipeline:
		return writeAs(ctx, entry, a.createPipeline, a.updatePipeline)
	case bundle.KindWebhookSubscription:
		return writeAs(ctx, entry, a.createSubscription, a.updateSubscription)
	case bundle.KindSchedule:
		return writeAs(ctx, entry, a.applySchedule, a.applySchedule)
	default:
		return internalError("failed to apply the bundle", fmt.Errorf("the diff writes a %s", entry.ResourceType))
	}
}

func writeAs[T any](ctx context.Context, entry *bundle.DiffEntry, create, update func(context.Context, *bundle.DiffEntry, *T) error) error {
	spec, ok := bundle.Desired[T](entry)
	if !ok {
		return internalError("failed to apply the bundle", fmt.Errorf("the diff has no content for a %s", entry.ResourceType))
	}
	if entry.Action == bundle.DiffCreate {
		return create(ctx, entry, spec)
	}
	return update(ctx, entry, spec)
}

// idOf returns the id of a slug that another resource names, and "" for none. The diff found every slug in the
// project or the bundle, so a missing one is a resource of the bundle that was refused.
func (a *bundleApply) idOf(kind, slug string) (string, error) {
	if slug == "" {
		return "", nil
	}
	if id := a.ids[resourceName{kind, slug}]; id != "" {
		return id, nil
	}
	return "", huma.Error400BadRequest(fmt.Sprintf("uses %s %q, which was refused", kind, slug))
}

// validate checks the tags of a request whose route checks them before its handler.
func (a *bundleApply) validate(request any) error {
	if a.s.validate == nil {
		return nil
	}
	if err := a.s.validate.Struct(request); err != nil {
		return newValidationError(err)
	}
	return nil
}

// givenVariables are the variables that the bundle has a value for. The others keep what they hold.
func givenVariables(spec *bundle.EnvironmentSpec) map[string]string {
	return lo.OmitByValues(spec.Variables, []string{bundle.RedactedPlaceholder})
}

func (a *bundleApply) environmentRequest(spec *bundle.EnvironmentSpec) (CreateEnvironmentRequest, error) {
	parentID, err := a.idOf(bundle.KindEnvironment, spec.ParentSlug)
	if err != nil {
		return CreateEnvironmentRequest{}, err
	}
	req := CreateEnvironmentRequest{
		ProjectID: a.scope.ProjectID(), Name: spec.Name, Slug: spec.Slug, ParentID: parentID, Variables: givenVariables(spec),
	}
	err = a.validate(&req)
	return req, err
}

func (a *bundleApply) createEnvironment(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.EnvironmentSpec) error {
	req, err := a.environmentRequest(spec)
	if err != nil {
		return err
	}
	env, err := a.s.createEnvironment(ctx, req)
	if err != nil {
		return err
	}
	a.ids[resourceName{bundle.KindEnvironment, env.Slug}] = env.ID
	return a.wrote(ctx, entry, env.ID, domain.AuditActionEnvironmentCreated, environmentCreatedDetails(env))
}

func (a *bundleApply) updateEnvironment(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.EnvironmentSpec) error {
	req, err := a.environmentRequest(spec)
	if err != nil {
		return err
	}
	env, err := ownedEnvironment(ctx, a.s.environmentStore(), a.scope, a.ids[resourceName{bundle.KindEnvironment, spec.Slug}])
	if err != nil {
		return err
	}
	var edit UpdateEnvironmentRequest
	if slices.Contains(entry.Fields, "name") {
		edit.Name = &req.Name
	}
	if slices.Contains(entry.Fields, "parent_slug") {
		edit.ParentID = &req.ParentID
	}
	if edit.Name != nil || edit.ParentID != nil {
		if err := a.s.editEnvironment(ctx, a.scope, env, &edit); err != nil {
			return err
		}
	}
	// An edit of variables replaces all of them, and the bundle may name only some.
	if len(req.Variables) > 0 {
		if err := a.s.mergeEnvironmentVariables(ctx, a.scope, env, req.Variables); err != nil {
			return err
		}
	}
	return a.wrote(ctx, entry, env.ID, domain.AuditActionEnvironmentUpdated, map[string]any{fieldName: env.Name, fieldSlug: env.Slug})
}

func (a *bundleApply) jobGroupRequest(spec *bundle.JobGroupSpec) (CreateJobGroupRequest, error) {
	req := CreateJobGroupRequest{ProjectID: a.scope.ProjectID(), Name: spec.Name, Slug: spec.Slug, Description: spec.Description}
	err := a.validate(&req)
	return req, err
}

func (a *bundleApply) createJobGroup(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.JobGroupSpec) error {
	req, err := a.jobGroupRequest(spec)
	if err != nil {
		return err
	}
	group, err := a.s.createJobGroup(ctx, req)
	if err != nil {
		return err
	}
	a.ids[resourceName{bundle.KindJobGroup, group.Slug}] = group.ID
	return a.wrote(ctx, entry, group.ID, domain.AuditActionJobGroupCreated, map[string]any{fieldName: group.Name, fieldSlug: group.Slug})
}

func (a *bundleApply) updateJobGroup(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.JobGroupSpec) error {
	req, err := a.jobGroupRequest(spec)
	if err != nil {
		return err
	}
	group, err := ownedJobGroup(ctx, a.s.jobGroupStore(), a.scope, a.ids[resourceName{bundle.KindJobGroup, spec.Slug}])
	if err != nil {
		return err
	}
	edit := UpdateJobGroupRequest{Name: &req.Name, Description: &req.Description}
	if err := a.s.editJobGroup(ctx, a.scope, group, edit); err != nil {
		return err
	}
	return a.wrote(ctx, entry, group.ID, domain.AuditActionJobGroupUpdated, map[string]any{fieldName: group.Name, fieldSlug: group.Slug})
}

func (a *bundleApply) jobReferences(spec *bundle.JobSpec) (environmentID, groupID string, err error) {
	if environmentID, err = a.idOf(bundle.KindEnvironment, spec.EnvironmentSlug); err != nil {
		return "", "", err
	}
	groupID, err = a.idOf(bundle.KindJobGroup, spec.GroupSlug)
	return environmentID, groupID, err
}

func (a *bundleApply) createJob(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.JobSpec) error {
	req := CreateJobRequest{ProjectID: a.scope.ProjectID(), RetryPolicy: jobRetryPolicy(spec)}
	if err := copySettings(&req, spec, allBut(jobFieldsApart)); err != nil {
		return internalError("failed to apply the bundle", err)
	}
	var err error
	if req.EnvironmentID, req.GroupID, err = a.jobReferences(spec); err != nil {
		return err
	}
	job, err := a.s.prepareJob(ctx, req)
	if err != nil {
		return err
	}
	// A create request cannot ask for a boost of 0, which a job can have.
	job.RetryPriorityBoost = lo.FromPtrOr(spec.RetryPriorityBoost, job.RetryPriorityBoost)
	if err := a.s.setJobWebhookURL(ctx, job, spec.WebhookURL); err != nil {
		return err
	}
	if err := a.s.insertJob(ctx, job, "failed to create job"); err != nil {
		return err
	}
	a.ids[resourceName{bundle.KindJob, job.Slug}] = job.ID
	a.newJobs = append(a.newJobs, job)
	return a.wrote(ctx, entry, job.ID, domain.AuditActionJobCreated, jobCreatedDetails(job))
}

func (a *bundleApply) updateJob(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.JobSpec) error {
	job, err := a.s.ownedJob(ctx, a.ids[resourceName{bundle.KindJob, spec.Slug}])
	if err != nil {
		return err
	}
	fields := clearJobSettings(job, spec, entry.Fields)
	var req UpdateJobRequest
	if err := copySettings(&req, spec, theseBut(fields, jobFieldsApart)); err != nil {
		return internalError("failed to apply the bundle", err)
	}
	if slices.Contains(fields, "retry_policy") {
		req.RetryPolicy = jobRetryPolicy(spec)
	}
	environmentID, groupID, err := a.jobReferences(spec)
	if err != nil {
		return err
	}
	if slices.Contains(fields, "environment_slug") {
		req.EnvironmentID = &environmentID
	}
	if slices.Contains(fields, "group_slug") {
		req.GroupID = &groupID
	}
	if err := validateUpdateJobRequestFields(req); err != nil {
		return err
	}
	if slices.Contains(fields, "webhook_url") {
		if err := a.s.setJobWebhookURL(ctx, job, spec.WebhookURL); err != nil {
			return err
		}
	}
	if err := a.s.editJob(ctx, job, req); err != nil {
		return err
	}
	a.changedJobs = append(a.changedJobs, job)
	return a.wrote(ctx, entry, job.ID, domain.AuditActionJobUpdated, map[string]any{
		fieldChanges: sanitizedJobUpdateAuditChanges(req), fieldName: job.Name, fieldSlug: job.Slug,
	})
}

func (a *bundleApply) stepRequests(spec *bundle.PipelineSpec) ([]pipelineStepRequest, error) {
	requests := make([]pipelineStepRequest, len(spec.Steps))
	for i := range spec.Steps {
		step, req := &spec.Steps[i], &requests[i]
		if err := copySettings(req, step, allBut(stepFieldsApart)); err != nil {
			return nil, internalError("failed to apply the bundle", err)
		}
		req.ApprovalApprovers = lo.Map(req.ApprovalApprovers, func(entry string, _ int) string { return publicid.StoredApprover(entry) })
		for _, reference := range []struct {
			kind, slug string
			id         *string
		}{
			{bundle.KindJob, step.JobSlug, &req.JobID},
			{bundle.KindJob, step.CompensationJobSlug, &req.CompensationJobID},
			{bundle.KindPipeline, step.SubPipelineSlug, &req.SubPipelineID},
		} {
			var err error
			if *reference.id, err = a.idOf(reference.kind, reference.slug); err != nil {
				return nil, err
			}
		}
	}
	return requests, nil
}

func (a *bundleApply) createPipeline(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.PipelineSpec) error {
	req := createPipelineRequest{ProjectID: a.scope.ProjectID()}
	if err := copySettings(&req, spec, allBut(pipelineFieldsApart)); err != nil {
		return internalError("failed to apply the bundle", err)
	}
	var err error
	if req.Steps, err = a.stepRequests(spec); err != nil {
		return err
	}
	environmentID, err := a.idOf(bundle.KindEnvironment, spec.EnvironmentSlug)
	if err != nil {
		return err
	}
	// The caller has the whole project, so it may make a pipeline that belongs to one environment.
	pipeline, steps, err := a.s.createPipeline(store.ContextWithCallerEnvironment(ctx, environmentID), req)
	if err != nil {
		return err
	}
	a.ids[resourceName{bundle.KindPipeline, pipeline.Slug}] = pipeline.ID
	return a.wrote(ctx, entry, pipeline.ID, domain.AuditActionPipelineCreated, pipelineCreatedDetails(pipeline, len(steps)))
}

func (a *bundleApply) updatePipeline(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.PipelineSpec) error {
	if slices.Contains(entry.Fields, "environment_slug") {
		return huma.Error400BadRequest("environment_slug: a pipeline cannot move to another environment")
	}
	var req updatePipelineRequest
	if err := copySettings(&req, spec, theseBut(entry.Fields, pipelineFieldsApart)); err != nil {
		return internalError("failed to apply the bundle", err)
	}
	if slices.ContainsFunc(entry.Fields, func(field string) bool { return strings.HasPrefix(field, "steps.") }) {
		steps, err := a.stepRequests(spec)
		if err != nil {
			return err
		}
		req.Steps = &steps
	}
	if err := validateUpdatePipelineRequest(&req); err != nil {
		return err
	}
	pipeline, err := a.s.ownedPipeline(ctx, a.ids[resourceName{bundle.KindPipeline, spec.Slug}])
	if err != nil {
		return err
	}
	state, err := a.s.editPipeline(ctx, pipeline, req)
	if err != nil {
		return err
	}
	return a.wrote(ctx, entry, pipeline.ID, domain.AuditActionPipelineUpdated, map[string]any{
		fieldName: pipeline.Name, fieldSlug: pipeline.Slug,
		fieldPreviousVersionID: state.previousVersionID, fieldNewVersion: pipeline.Version,
	})
}

func (a *bundleApply) subscriptionRequest(spec *bundle.WebhookSubscriptionSpec) (CreateWebhookSubscriptionRequest, error) {
	req := CreateWebhookSubscriptionRequest{
		ProjectID: a.scope.ProjectID(), WebhookURL: spec.URL, EventTypes: spec.Events, Enabled: spec.Enabled,
		Kinds: spec.Kinds, TopLevelOnly: spec.TopLevelOnly,
	}
	err := a.validate(&req)
	return req, err
}

func (a *bundleApply) createSubscription(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.WebhookSubscriptionSpec) error {
	// The signing secret is dropped here. An answer that an idempotency key repeats cannot show it, so the
	// owner rotates the secret to see one.
	req, err := a.subscriptionRequest(spec)
	if err != nil {
		return err
	}
	sub, _, err := a.s.newWebhookSubscription(ctx, req)
	if err != nil {
		return err
	}
	return a.wrote(ctx, entry, sub.ID, domain.AuditActionWebhookSubscriptionCreated, subscriptionDetails(sub))
}

func (a *bundleApply) updateSubscription(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.WebhookSubscriptionSpec) error {
	// The active one of a URL comes first, and then the newest, as the diff chose.
	stored, ok := lo.Find(a.current.Subscriptions, func(sub domain.WebhookSubscription) bool { return sub.WebhookURL == spec.URL })
	if !ok {
		return internalError("failed to apply the bundle", errors.New("the diff updates a subscription the project does not have"))
	}
	if _, err := a.subscriptionRequest(spec); err != nil {
		return err
	}
	if err := checkWebhookEventTypes(spec.Events); err != nil {
		return err
	}
	if err := checkWebhookKinds(spec.Kinds); err != nil {
		return err
	}
	sub := stored
	sub.EventTypes, sub.Active, sub.Kinds, sub.TopLevelOnly = spec.Events, spec.IsEnabled(), spec.Kinds, spec.TopLevelOnly
	if err := a.s.projectConfigStore().ChangeWebhookSubscription(ctx, a.scope, &sub); err != nil {
		return webhookSubscriptionWriteError(err, "failed to update webhook subscription")
	}
	return a.wrote(ctx, entry, sub.ID, domain.AuditActionWebhookSubscriptionUpdated, subscriptionDetails(&sub))
}
