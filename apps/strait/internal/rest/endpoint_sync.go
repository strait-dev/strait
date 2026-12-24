package rest

import (
	"cmp"
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"net/url"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
	"strait/internal/workflows"
)

// The sync of an endpoint: Strait makes the signed describe call to the address where serve() answers, and
// registers what it answers with, workflows and jobs, all or none. The describe call waits on the customer's code, so
// the route runs outside the request transaction (bypassRLSTxBuffer) and opens its own after the call.

// endpointSyncAPI is the sync of an endpoint. It registers through the workflows module and writes jobs through the
// checks of the job routes.
type endpointSyncAPI struct{ s *Server }

// syncPath is the route of a sync.
const syncPath = "/v2/endpoints/sync"

// The statuses of a sync and of each workflow and job in it.
const (
	syncCreated   = "created"
	syncUpdated   = "updated"
	syncUnchanged = "unchanged"
	// syncDeleted is only for a schedule.
	syncDeleted = "deleted"
)

// EndpointSyncStore is what a sync reads and writes besides a registration and the jobs.
type EndpointSyncStore interface {
	GetEnvironmentBySlug(ctx context.Context, scope store.ProjectScope, slug string) (*domain.Environment, error)
	ReadWorkflowEndpointSecret(ctx context.Context, scope store.TenantScope, url string) (crypto.Secret, error)
	KeepWorkflowEndpoint(ctx context.Context, scope store.TenantScope, url string, secret crypto.Secret, mayChangeTargets bool) (store.KeptEndpoint, error)
	ListMissingWorkflows(ctx context.Context, scope store.TenantScope, present []string) ([]string, error)
	ListCodeSchedules(ctx context.Context, scope store.TenantScope, targetIDs []string) ([]domain.Schedule, error)
}

var _ EndpointSyncStore = (*store.Queries)(nil)

// SyncEndpointRequest is the body of a sync.
type SyncEndpointRequest struct {
	URL           string `json:"url" minLength:"1" maxLength:"2048" doc:"Where serve() answers, such as https://app.example.com/api/strait. It must pass the SSRF guard."`
	Environment   string `json:"environment" minLength:"1" maxLength:"128" doc:"The slug of the environment of the project that receives the code."`
	SigningSecret string `json:"signing_secret,omitempty" minLength:"32" maxLength:"4096" doc:"The signing secret of the endpoint, 32 to 4096 bytes. Needed when the endpoint is new to Strait or its secret changed. Setting it needs secrets:write."`
}

// SyncEndpointInput is a sync.
type SyncEndpointInput struct {
	Body SyncEndpointRequest
}

// SyncedItem is what a sync did with one workflow or job.
type SyncedItem struct {
	Slug   string `json:"slug"`
	Status string `json:"status" enum:"created,updated,unchanged" doc:"created: a new code version or job. updated: a known code version made current again or moved, or a job whose address, schemas, settings or secret changed. unchanged: nothing."`
	// ChangedFields names the fields of a job, never their values: one of them is its secret.
	ChangedFields []string `json:"changed_fields,omitempty" doc:"The fields of an updated job that changed."`
}

// SyncedSchedule is what a sync did with one schedule made by code.
type SyncedSchedule struct {
	Name          string   `json:"name" doc:"The name of the schedule in Strait. It starts with code:."`
	TargetKind    string   `json:"target_kind" enum:"job,workflow"`
	TargetSlug    string   `json:"target_slug"`
	Status        string   `json:"status" enum:"created,updated,unchanged,deleted" doc:"deleted: the code has the schedule no more."`
	ChangedFields []string `json:"changed_fields,omitempty" doc:"The fields of an updated schedule that changed."`
}

// SyncEndpointResponse is the answer of a sync.
type SyncEndpointResponse struct {
	CodeVersion      string           `json:"code_version" doc:"The code version the endpoint reported."`
	URL              string           `json:"url" doc:"The address the sync called."`
	PerBuildURL      string           `json:"per_build_url,omitempty" doc:"The address of this one build, which the code version and the jobs are registered at. Absent when the host of the endpoint gives none."`
	Status           string           `json:"status" enum:"created,updated,unchanged" doc:"created when a code version is new for the environment, updated when the sync changed something else, unchanged when it changed nothing."`
	Workflows        []SyncedItem     `json:"workflows" doc:"One entry for each workflow the endpoint answered with."`
	Jobs             []SyncedItem     `json:"jobs" doc:"One entry for each job the endpoint answered with."`
	Schedules        []SyncedSchedule `json:"schedules" doc:"One entry for each schedule the code declares for its jobs and workflows, and one for each that left the code."`
	MissingWorkflows []string         `json:"missing_workflows" doc:"The workflows of the environment the endpoint no longer answers with. They stay."`
}

// SyncEndpointOutput is the answer of a sync.
type SyncEndpointOutput struct {
	Body *SyncEndpointResponse
}

func (a endpointSyncAPI) register(t *Table) {
	Add(t, Op[SyncEndpointInput, SyncEndpointOutput]{
		ID: "sync-endpoint", Method: http.MethodPost, Path: syncPath,
		Summary: "Sync an endpoint", Tag: tagWorkflows,
		Description: "Makes the signed describe call to the address where serve() answers and registers what it answers with: " +
			"its code version, its per-build URL, its workflows and its jobs, all or none. The code version becomes current, " +
			"also a known one, so a sync of an older build rolls back; running runs keep their version. The same code version " +
			"with the same definitions changes nothing. A setting of a job that the code sets is applied, and one it does not set " +
			"stays. The schedules the code declares, whose names start with code:, are created, updated or deleted to match it, " +
			"which needs schedules:write and the permission to trigger each job or workflow whose schedules change. Workflows the endpoint no longer has are listed in missing_workflows and stay. " +
			"A new endpoint needs signing_secret, and setting it needs secrets:write, as does moving a workflow or a job with secrets " +
			"to another address. Errors: 404 environment_not_found, 422 ssrf_blocked, signing_secret_required or describe_invalid, " +
			"502 endpoint_unreachable or describe_signature_invalid.",
		Plane: PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionDeploymentsWrite), Idempotent: true,
		Limit:  PerMinute(workflowRegisterRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{
			CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed,
			CodeRateLimited, CodeInternalError, CodeBadGateway, CodeServiceUnavailable,
		},
		Handle: a.handleSyncEndpoint,
	})
}

// syncTarget is what a sync resolved before it calls the endpoint.
type syncTarget struct {
	projectID   string
	environment *domain.Environment
	scope       store.TenantScope
	// secret signs the describe call and is registered with the endpoint.
	secret crypto.Secret
	// mayChangeTargets is secrets:write.
	mayChangeTargets bool
}

func (a endpointSyncAPI) handleSyncEndpoint(ctx context.Context, input *SyncEndpointInput) (*SyncEndpointOutput, error) {
	if a.s.workflows == nil {
		return nil, huma.Error503ServiceUnavailable("workflows are not available")
	}
	body := &input.Body
	// The address is checked first, so a refused one is refused alike on every server.
	if err := a.s.workflows.CheckSyncURL(ctx, "url", body.URL); err != nil {
		return nil, workflowAPIError(err)
	}
	syncStore, err := areaStoreOf[EndpointSyncStore](a.s.store)
	if err != nil {
		return nil, err
	}
	target, err := a.resolveSyncTarget(ctx, syncStore, body)
	if err != nil {
		return nil, err
	}
	defer target.secret.Destroy()

	desc, err := a.s.workflows.Describe(ctx, body.URL, target.secret)
	if err != nil {
		return nil, workflowAPIError(err)
	}
	if err := checkDescribedJobs(desc.Jobs); err != nil {
		return nil, err
	}

	var out *syncOutcome
	err = a.inSyncTx(ctx, target.projectID, func(ctx context.Context) error {
		out, err = a.writeSync(ctx, syncStore, target, body, desc)
		return err
	})
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, internalError("the sync committed without an outcome", nil)
	}
	a.afterSync(ctx, out)
	return &SyncEndpointOutput{Body: out.response}, nil
}

// resolveSyncTarget finds the environment, checks the caller may sync to it and set the secret it names, checks the
// address, and finds the secret of the describe call: the one named, else the one Strait holds for the address.
func (a endpointSyncAPI) resolveSyncTarget(ctx context.Context, syncStore EndpointSyncStore, body *SyncEndpointRequest) (*syncTarget, error) {
	projectID := projectIDFromContext(ctx)
	projectScope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	env, err := syncStore.GetEnvironmentBySlug(ctx, projectScope, body.Environment)
	if errors.Is(err, store.ErrEnvironmentNotFound) {
		return nil, syncRefusal(http.StatusNotFound, workflows.CodeEnvironmentNotFound, "environment", "the project has no environment with this slug")
	}
	if err != nil {
		return nil, internalError("failed to resolve environment", err)
	}
	if bound := environmentIDFromContext(ctx); bound != "" && bound != env.ID {
		return nil, huma.Error403Forbidden("the key is bound to another environment")
	}
	target := &syncTarget{projectID: projectID, environment: env, mayChangeTargets: a.s.hasProjectPermission(ctx, domain.PermissionSecretsWrite)}
	if body.SigningSecret != "" && !target.mayChangeTargets {
		return nil, huma.Error403Forbidden("setting signing_secret also needs secrets:write")
	}
	if target.scope, err = store.NewScope(projectID, env.ID); err != nil {
		return nil, internalError("failed to scope the sync", err)
	}
	if target.secret, err = describeSecret(ctx, syncStore, target.scope, body); err != nil {
		return nil, err
	}
	return target, nil
}

// describeSecret is the secret the describe call is signed with: the one the sync names, else the one Strait holds
// for the address.
func describeSecret(ctx context.Context, syncStore EndpointSyncStore, scope store.TenantScope, body *SyncEndpointRequest) (crypto.Secret, error) {
	if body.SigningSecret != "" {
		return crypto.NewSecretString(body.SigningSecret), nil
	}
	secret, err := syncStore.ReadWorkflowEndpointSecret(ctx, scope, body.URL)
	if errors.Is(err, store.ErrWorkflowNotFound) {
		return crypto.Secret{}, syncRefusal(http.StatusUnprocessableEntity, workflows.CodeSigningSecretRequired, "signing_secret",
			"Strait has no endpoint at this address in the environment: send its signing_secret")
	}
	if err != nil {
		return crypto.Secret{}, internalError("failed to read the endpoint secret", err)
	}
	return secret, nil
}

// syncOutcome is what a sync wrote, and what is left to do after its commit.
type syncOutcome struct {
	response      *SyncEndpointResponse
	createdJobs   []*domain.Job
	updatedJobs   []*domain.Job
	jobUpdateKeys map[string][]string
	// targets are the ids of the jobs and workflows of the description.
	targets syncTargets
}

// newSyncOutcome is the outcome of a sync that has written nothing yet.
func newSyncOutcome(address string, desc *workflows.Description) *syncOutcome {
	return &syncOutcome{
		response: &SyncEndpointResponse{
			CodeVersion: desc.CodeVersion, URL: address, PerBuildURL: desc.PerBuildURL, Status: syncUnchanged,
			Workflows: make([]SyncedItem, 0, len(desc.Workflows)), Jobs: make([]SyncedItem, 0, len(desc.Jobs)),
			Schedules: make([]SyncedSchedule, 0, len(desc.Schedules)),
		},
		jobUpdateKeys: map[string][]string{}, targets: syncTargets{},
	}
}

// writeSync registers the description, in the transaction of the sync.
func (a endpointSyncAPI) writeSync(ctx context.Context, syncStore EndpointSyncStore, target *syncTarget, body *SyncEndpointRequest, desc *workflows.Description) (*syncOutcome, error) {
	if len(desc.Schedules) > 0 {
		// The create of a schedule takes this lock before the row of its target. Below, the rows of the targets come first.
		if err := a.s.lockCreate(ctx, target.projectID, usage.LimitCronSchedules); err != nil {
			return nil, err
		}
	}
	out := newSyncOutcome(body.URL, desc)
	changed, err := a.writeDescription(ctx, syncStore, target, body, desc, out)
	if err != nil {
		return nil, err
	}
	if changed && out.response.Status == syncUnchanged {
		out.response.Status = syncUpdated
	}
	present := make([]string, len(desc.Workflows))
	for i := range desc.Workflows {
		present[i] = desc.Workflows[i].Slug
	}
	if out.response.MissingWorkflows, err = syncStore.ListMissingWorkflows(ctx, target.scope, present); err != nil {
		return nil, internalError("failed to list missing workflows", err)
	}
	return out, nil
}

// writeDescription writes the workflows, the address, the jobs and the schedules, in the order of their locks, and
// reports whether one of them changed.
func (a endpointSyncAPI) writeDescription(ctx context.Context, syncStore EndpointSyncStore, target *syncTarget, body *SyncEndpointRequest, desc *workflows.Description, out *syncOutcome) (bool, error) {
	registered := cmp.Or(desc.PerBuildURL, body.URL)
	workflowsChanged, err := a.registerSyncedWorkflows(ctx, target, desc, registered, string(target.secret.Reveal()), out)
	if err != nil {
		return false, err
	}
	rotated, err := keepSyncedAddress(ctx, syncStore, target, body.URL, registered != body.URL || len(desc.Workflows) == 0)
	if err != nil {
		return false, err
	}
	jobsChanged, err := a.syncJobs(ctx, target, body, registered, desc.Jobs, out)
	if err != nil {
		return false, err
	}
	schedulesChanged, err := a.syncSchedules(ctx, syncStore, target, desc.Schedules, out)
	if err != nil {
		return false, err
	}
	return workflowsChanged || rotated || jobsChanged || schedulesChanged, nil
}

// keepSyncedAddress keeps an endpoint for the address the sync names when the registration did not, so the next sync
// finds the secret of its describe call there, also when the code version runs at a per-build URL. It reports a
// rotation of the secret.
func keepSyncedAddress(ctx context.Context, syncStore EndpointSyncStore, target *syncTarget, address string, needed bool) (bool, error) {
	if !needed {
		return false, nil
	}
	kept, err := syncStore.KeepWorkflowEndpoint(ctx, target.scope, address, target.secret, target.mayChangeTargets)
	if errors.Is(err, store.ErrWorkflowTargetLocked) {
		return false, huma.Error403Forbidden("changing the secret of a workflow endpoint also needs secrets:write")
	}
	if err != nil {
		return false, internalError("failed to keep the endpoint", err)
	}
	return kept.Rotated, nil
}

// registerSyncedWorkflows registers the workflows of a description at registered, as current, and fills their entries
// of the answer. changed reports a known code version made current again or moved.
func (a endpointSyncAPI) registerSyncedWorkflows(ctx context.Context, target *syncTarget, desc *workflows.Description, registered, secret string, out *syncOutcome) (changed bool, err error) {
	if len(desc.Workflows) == 0 {
		return false, nil
	}
	reply, err := a.s.workflows.Register(ctx, target.scope, &workflows.RegisterRequest{
		Protocol: desc.Protocol, CodeVersion: desc.CodeVersion, SDKName: desc.SDKName, SDKVersion: desc.SDKVersion,
		URL: registered, SigningSecret: secret, Activate: true, MayChangeTargets: target.mayChangeTargets,
		Workflows: desc.Workflows,
	})
	if err != nil {
		return false, workflowAPIError(err)
	}
	for _, w := range reply.Workflows {
		status := syncUnchanged
		switch {
		case w.Status == syncCreated:
			status = syncCreated
			out.response.Status = syncCreated
		case w.Changed:
			status, changed = syncUpdated, true
		}
		out.response.Workflows = append(out.response.Workflows, SyncedItem{Slug: w.Slug, Status: status})
		out.targets.add(domain.ScheduleTargetWorkflow, w.Slug, w.WorkflowID)
	}
	return changed, nil
}

// syncJobs creates the jobs the endpoint describes that the environment does not have, and updates those whose
// address, schemas, settings or secret differ from the description, as the SDK's registration does. What the code
// does not set, the name of the job included, is the project's and is left alone.
func (a endpointSyncAPI) syncJobs(ctx context.Context, target *syncTarget, body *SyncEndpointRequest, registered string, jobs []workflows.DescribedJob, out *syncOutcome) (bool, error) {
	changed := false
	for i := range jobs {
		item, err := a.syncJob(ctx, target, body, registered, &jobs[i], out)
		if err != nil {
			return false, describedRefusal(describedJobField(i), err)
		}
		out.response.Jobs = append(out.response.Jobs, item)
		changed = changed || item.Status != syncUnchanged
	}
	return changed, nil
}

// syncJob brings one job in step with its description and returns what it did.
func (a endpointSyncAPI) syncJob(ctx context.Context, target *syncTarget, body *SyncEndpointRequest, registered string, described *workflows.DescribedJob, out *syncOutcome) (SyncedItem, error) {
	item := SyncedItem{Slug: described.Slug, Status: syncUnchanged}
	endpointURL, err := jobEndpointURL(registered, described.Slug)
	if err != nil {
		return item, internalError("failed to build the job address", err)
	}
	existing, err := a.s.jobStore().GetJobBySlug(ctx, target.scope, described.Slug)
	if errors.Is(err, store.ErrJobNotFound) {
		job, err := a.createSyncedJob(ctx, target, body, endpointURL, described)
		if err != nil {
			return item, err
		}
		out.createdJobs = append(out.createdJobs, job)
		out.targets.add(domain.ScheduleTargetJob, job.Slug, job.ID)
		item.Status = syncCreated
		return item, nil
	}
	if err != nil {
		return item, internalError("failed to get job", err)
	}
	out.targets.add(domain.ScheduleTargetJob, existing.Slug, existing.ID)
	req, keys, err := a.syncedJobChanges(existing, body, endpointURL, described)
	if err != nil || len(keys) == 0 {
		return item, err
	}
	job, err := editRow(ctx, a.s, store.EditedJob, existing.ID, func(ctx context.Context) (*domain.Job, string, error) {
		job, err := a.s.ownedJob(ctx, existing.ID)
		if err != nil {
			return nil, "", err
		}
		if err := a.s.editJob(ctx, job, req); err != nil {
			return nil, job.ProjectID, err
		}
		return job, job.ProjectID, nil
	})
	if err != nil {
		return item, err
	}
	out.updatedJobs = append(out.updatedJobs, job)
	out.jobUpdateKeys[job.ID] = keys
	item.Status, item.ChangedFields = syncUpdated, keys
	return item, nil
}

// createSyncedJob creates the job of a description through the checks and the admission of POST /v2/jobs. Its name
// is its slug, as the SDK names a job that names none.
func (a endpointSyncAPI) createSyncedJob(ctx context.Context, target *syncTarget, body *SyncEndpointRequest, endpointURL string, described *workflows.DescribedJob) (*domain.Job, error) {
	req := CreateJobRequest{
		ProjectID: target.projectID, Name: described.Slug, Slug: described.Slug, EndpointURL: endpointURL,
		PayloadSchema: described.InputSchema, ResultSchema: described.ResultSchema, EnvironmentID: target.environment.ID,
		EndpointSigningSecret: body.SigningSecret,
	}
	if err := createWithSettings(&req, &described.Settings); err != nil {
		return nil, err
	}
	job, err := a.s.prepareJob(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := a.s.insertJob(ctx, job, "failed to create job"); err != nil {
		return nil, err
	}
	return job, nil
}

// syncedJobChanges is the update that brings a job in step with its description, and the names of the fields it
// changes. A schema the description does not have is left as the job has it.
func (a endpointSyncAPI) syncedJobChanges(job *domain.Job, body *SyncEndpointRequest, endpointURL string, described *workflows.DescribedJob) (UpdateJobRequest, []string, error) {
	var req UpdateJobRequest
	var keys []string
	if job.EndpointURL != endpointURL {
		req.EndpointURL = &endpointURL
		keys = append(keys, fieldEndpointURL)
	}
	if described.InputSchema != nil && !sameJSON(job.PayloadSchema, described.InputSchema) {
		schema := described.InputSchema
		req.PayloadSchema = &schema
		keys = append(keys, fieldPayloadSchema)
	}
	if described.ResultSchema != nil && !sameJSON(job.ResultSchema, described.ResultSchema) {
		schema := described.ResultSchema
		req.ResultSchema = &schema
		keys = append(keys, fieldResultSchema)
	}
	if body.SigningSecret != "" {
		same, err := a.sameEndpointSigningSecret(job.EndpointSigningSecret, body.SigningSecret)
		if err != nil {
			return UpdateJobRequest{}, nil, internalError("failed to read the job's signing secret", err)
		}
		if !same {
			secret := body.SigningSecret
			req.EndpointSigningSecret = &secret
			keys = append(keys, fieldEndpointSigningSecret)
		}
	}
	settings, err := changeSettings(&req, job, &described.Settings)
	if err != nil {
		return UpdateJobRequest{}, nil, err
	}
	return req, append(keys, settings...), nil
}

// sameEndpointSigningSecret reports whether the sealed secret of a job is secret.
func (a endpointSyncAPI) sameEndpointSigningSecret(sealed, secret string) (bool, error) {
	if sealed == "" {
		return false, nil
	}
	opened, err := a.s.decryptEndpointSigningSecret(sealed)
	if err != nil {
		return false, err
	}
	return subtle.ConstantTimeCompare([]byte(opened), []byte(secret)) == 1, nil
}

// jobEndpointURL is the address of one job: the endpoint with ?strait_job=<slug>, which serve() routes a call by.
func jobEndpointURL(endpoint, slug string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	query := u.Query()
	query.Set("strait_job", slug)
	u.RawQuery = query.Encode()
	return u.String(), nil
}

// inSyncTx runs fn in a transaction of the project, as the request transaction would, and commits it. A server
// without a transaction pool (unit tests) runs fn as it is.
func (a endpointSyncAPI) inSyncTx(ctx context.Context, projectID string, fn func(context.Context) error) error {
	if a.s.txPool == nil {
		return fn(ctx)
	}
	tx, err := store.BeginRequestTx(ctx, a.s.txPool, projectID)
	if err != nil {
		return internalError("failed to begin the sync", err)
	}
	txCtx, end := store.ContextWithTxEnd(ctx, tx)
	if err := fn(txCtx); err != nil {
		rollbackDetached(ctx, tx, "after a refused sync")
		return err
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestCommitTimeout)
	defer cancel()
	if err := tx.Commit(commitCtx); err != nil {
		return internalError("failed to commit the sync", err)
	}
	end.Committed(context.WithoutCancel(ctx))
	return nil
}

// afterSync tells the caches and the analytics export about the jobs the sync wrote, and audits them.
func (a endpointSyncAPI) afterSync(ctx context.Context, out *syncOutcome) {
	for _, job := range out.createdJobs {
		a.s.enqueueJobMetadata(job)
		a.s.emitAuditEvent(auditContextWithProject(ctx, job.ProjectID), domain.AuditActionJobCreated, fieldJob, job.ID, jobCreatedDetails(job))
	}
	for _, job := range out.updatedJobs {
		a.s.invalidateWorkerJobCache(ctx, job.ID, job.CacheVersion)
		a.s.enqueueJobMetadata(job)
		a.s.emitAuditEvent(auditContextWithProject(ctx, job.ProjectID), domain.AuditActionJobUpdated, fieldJob, job.ID, map[string]any{
			fieldChanges: out.jobUpdateKeys[job.ID],
			fieldName:    job.Name,
			fieldSlug:    job.Slug,
		})
	}
}

// syncRefusal is a refusal of a sync with its own code.
func syncRefusal(status int, code, field, message string) error {
	return &typedAPIError{status: status, apiError: APIError{Code: code, Message: message, Field: field, Details: []string{"field: " + field}}}
}
