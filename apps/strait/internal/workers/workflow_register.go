package workers

import (
	"context"
	"errors"
	"log/slog"
	"strconv"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// Workflow registration by a worker. A worker lists the workflows of its build when it connects,
// and the answer in Connected has one entry for each. An entry that is refused does not close the
// stream: the worker serves its jobs and the workflows that were accepted, and gets no call of
// the others.

// The codes of the protocol's errors.json that a worker's registration answers with.
const (
	workflowCodeBadRequest          = "bad_request"
	workflowCodeForbidden           = "forbidden"
	workflowCodeVersionConflict     = "code_version_conflict"
	workflowCodeInternal            = "internal_error"
	workflowCodeServiceUnavailable  = "service_unavailable"
	workflowStatusCreated           = "created"
	workflowStatusUnchanged         = "unchanged"
	workflowRegistrationFieldPrefix = "registration.workflows["
)

// workerWorkflows is what the registration of a worker's workflows came to.
type workerWorkflows struct {
	codeVersion string
	// served holds the slugs the worker may be called for in codeVersion.
	served map[string]struct{}
	answer []*workerv1.WorkflowRegistered
}

// registerWorkerWorkflows registers the workflows of reg. A key with workflows:write registers
// new code versions; any other key serves only versions that are registered already with the
// same definition. Moving a workflow that exists from an endpoint to workers also needs
// secrets:write, as over the API.
func (s *workerService) registerWorkerWorkflows(ctx context.Context, apiKey *domain.APIKey, reg *workerv1.WorkerRegistration) workerWorkflows {
	defs := reg.GetWorkflows()
	if len(defs) == 0 {
		return workerWorkflows{}
	}
	out := workerWorkflows{codeVersion: reg.GetCodeVersion(), answer: make([]*workerv1.WorkflowRegistered, len(defs))}
	for i, def := range defs {
		out.answer[i] = &workerv1.WorkflowRegistered{Slug: def.GetSlug()}
	}
	if refusal := s.refuseWorkerRegistration(reg); refusal != nil {
		return out.refuseAll(refusal)
	}
	scope, err := workerScope(apiKey)
	if err != nil {
		return out.refuseAll(&workerv1.WorkflowError{Code: workflowCodeInternal, Message: workflowNotStored})
	}

	registration := &store.WorkflowRegistration{
		CodeVersion: reg.GetCodeVersion(), Protocol: reg.GetProtocolVersion(), SDKName: reg.GetSdkLanguage(),
		SDKVersion: reg.GetSdkVersion(), Queues: reg.GetQueues(),
		MayChangeTargets: domain.HasScope(apiKey.Scopes, domain.PermissionSecretsWrite),
	}
	places := checkWorkerDefinitions(defs, out.answer, registration)
	if len(registration.Workflows) == 0 {
		return out
	}
	if domain.HasScope(apiKey.Scopes, domain.PermissionWorkflowsWrite) {
		s.storeWorkerWorkflows(ctx, scope, registration, places, out.answer)
	} else {
		s.matchWorkerWorkflows(ctx, scope, registration, places, out.answer)
	}
	out.served = make(map[string]struct{}, len(defs))
	for _, entry := range out.answer {
		if entry.GetError() == nil {
			out.served[entry.GetSlug()] = struct{}{}
		}
	}
	return out
}

// workflowNotStored is the message of a registration the store failed, which says nothing of why.
const workflowNotStored = "the registration could not be stored"

// refuseWorkerRegistration returns the refusal of a whole registration, or nil.
func (s *workerService) refuseWorkerRegistration(reg *workerv1.WorkerRegistration) *workerv1.WorkflowError {
	switch {
	case s.queries == nil:
		return &workerv1.WorkflowError{Code: workflowCodeServiceUnavailable, Message: "this gateway does not run workflows"}
	case !domain.ValidCodeVersion(reg.GetCodeVersion()):
		return &workerv1.WorkflowError{
			Code: workflowCodeBadRequest, Field: "registration.code_version",
			Message: "code_version must be 1 to 128 characters of letters, digits and ._:+/@-, starting with a letter or digit",
		}
	case len(reg.GetWorkflows()) > domain.MaxWorkflowsPerRegistration:
		return &workerv1.WorkflowError{
			Code: workflowCodeBadRequest, Field: "registration.workflows",
			Message: "a registration holds at most " + strconv.Itoa(domain.MaxWorkflowsPerRegistration) + " workflows",
		}
	}
	return nil
}

// refuseAll gives every workflow of the registration its own copy of refusal, and serves none.
func (w workerWorkflows) refuseAll(refusal *workerv1.WorkflowError) workerWorkflows {
	for _, entry := range w.answer {
		entry.Error = &workerv1.WorkflowError{Code: refusal.GetCode(), Field: refusal.GetField(), Message: refusal.GetMessage()}
	}
	return w
}

func workerScope(apiKey *domain.APIKey) (store.TenantScope, error) {
	if apiKey.EnvironmentID != "" {
		return store.NewScope(apiKey.ProjectID, apiKey.EnvironmentID)
	}
	return store.NewProjectScope(apiKey.ProjectID)
}

// checkWorkerDefinitions adds each definition that is right to registration and refuses the
// others in answer. It returns, for each definition it added, its place in answer.
func checkWorkerDefinitions(defs []*workerv1.WorkflowDefinition, answer []*workerv1.WorkflowRegistered, registration *store.WorkflowRegistration) []int {
	places := make([]int, 0, len(defs))
	seen := make(map[string]struct{}, len(defs))
	for i, def := range defs {
		field := workflowRegistrationFieldPrefix + strconv.Itoa(i) + "]"
		definition, err := domain.NewWorkflowDefinition(field, &domain.WorkflowDefinitionInput{
			Slug: def.GetSlug(), Name: def.GetName(), Description: def.GetDescription(), InputSchema: def.GetInputSchemaJson(),
			Retry: def.GetRetryJson(), BudgetMS: def.GetBudgetMs(), TimeoutMS: def.GetTimeoutMs(), RunTimeoutMS: def.GetRunTimeoutMs(),
			VersionGone: domain.VersionGonePolicy(def.GetVersionGonePolicy()),
		})
		if err != nil {
			answer[i].Error = workflowFieldRefusal(err)
			continue
		}
		if _, ok := seen[def.GetSlug()]; ok {
			answer[i].Error = &workerv1.WorkflowError{Code: workflowCodeBadRequest, Field: field + ".slug", Message: "the slug is listed twice"}
			continue
		}
		seen[def.GetSlug()] = struct{}{}
		registration.Workflows = append(registration.Workflows, store.RegisteredDefinition{
			Slug: def.GetSlug(), Definition: definition, Hash: definition.Hash(),
			VersionGone: domain.VersionGonePolicy(def.GetVersionGonePolicy()),
		})
		places = append(places, i)
	}
	return places
}

func workflowFieldRefusal(err error) *workerv1.WorkflowError {
	if fieldErr, ok := errors.AsType[*domain.WorkflowFieldError](err); ok {
		return &workerv1.WorkflowError{Code: workflowCodeBadRequest, Field: fieldErr.Field, Message: fieldErr.Reason}
	}
	return &workerv1.WorkflowError{Code: workflowCodeBadRequest, Message: "the definition is not valid"}
}

// storeWorkerWorkflows registers the definitions. The store writes all of a registration or none,
// so a refused workflow is taken out and the rest is registered again, once for each refusal.
func (s *workerService) storeWorkerWorkflows(ctx context.Context, scope store.TenantScope, registration *store.WorkflowRegistration, places []int, answer []*workerv1.WorkflowRegistered) {
	for len(registration.Workflows) > 0 {
		out, err := s.queries.RegisterWorkflows(ctx, scope, registration)
		if err == nil {
			answerStored(out.Workflows, places, answer)
			return
		}
		refused, ok := errors.AsType[*store.WorkflowRefusedError](err)
		at := -1
		if ok {
			at = indexOfSlug(registration.Workflows, refused.Slug)
		}
		if at < 0 {
			slog.Warn("grpc worker registration: workflows not stored", fieldError, err)
			for _, place := range places {
				answer[place].Error = &workerv1.WorkflowError{Code: workflowCodeInternal, Message: workflowNotStored}
			}
			return
		}
		answer[places[at]].Error = workflowRefusal(workflowRegistrationFieldPrefix+strconv.Itoa(places[at])+"]", refused.Err)
		registration.Workflows = append(registration.Workflows[:at:at], registration.Workflows[at+1:]...)
		places = append(places[:at:at], places[at+1:]...)
	}
}

// answerStored fills the answer of each workflow the store registered.
func answerStored(workflows []store.RegisteredWorkflow, places []int, answer []*workerv1.WorkflowRegistered) {
	for i := range workflows {
		w := &workflows[i]
		status := workflowStatusUnchanged
		if w.Created {
			status = workflowStatusCreated
		}
		entry := answer[places[i]]
		entry.WorkflowId, entry.Status, entry.Current = publicid.Encode(domain.IDPrefixWorkflow, w.WorkflowID), status, w.Current
		entry.VersionGonePolicy = string(w.VersionGone)
	}
}

func indexOfSlug(definitions []store.RegisteredDefinition, slug string) int {
	for i := range definitions {
		if definitions[i].Slug == slug {
			return i
		}
	}
	return -1
}

// workflowRefusal takes the place of the workflow in the registration, such as workflows[2], as field.
func workflowRefusal(field string, err error) *workerv1.WorkflowError {
	switch {
	case errors.Is(err, store.ErrWorkflowSlug):
		return &workerv1.WorkflowError{Code: workflowCodeBadRequest, Field: field + ".slug", Message: domain.ErrSlugCharacters.Error()}
	case errors.Is(err, store.ErrCodeVersionConflict):
		return &workerv1.WorkflowError{
			Code:    workflowCodeVersionConflict,
			Message: "this code version is registered with another definition; deploy the build under a new code version",
		}
	case errors.Is(err, store.ErrWorkflowTargetLocked):
		return &workerv1.WorkflowError{
			Code:    workflowCodeForbidden,
			Message: "moving a workflow from its endpoint to workers also needs secrets:write",
		}
	}
	return &workerv1.WorkflowError{Code: workflowCodeInternal, Message: workflowNotStored}
}

// matchWorkerWorkflows answers for a key that may not register: a workflow is served when its
// code version is registered with the same definition, and refused otherwise.
func (s *workerService) matchWorkerWorkflows(ctx context.Context, scope store.TenantScope, registration *store.WorkflowRegistration, places []int, answer []*workerv1.WorkflowRegistered) {
	known, _, err := s.queries.GetRegisteredWorkflows(ctx, scope, registration)
	if err != nil {
		slog.Warn("grpc worker registration: workflows not read", fieldError, err)
		for _, place := range places {
			answer[place].Error = &workerv1.WorkflowError{Code: workflowCodeInternal, Message: "the registration could not be read"}
		}
		return
	}
	for i, w := range known.Workflows {
		entry := answer[places[i]]
		if w.VersionID == "" {
			entry.Error = &workerv1.WorkflowError{
				Code:    workflowCodeForbidden,
				Message: "this code version is not registered, and registering it needs workflows:write",
			}
			continue
		}
		entry.WorkflowId, entry.Status, entry.Current = publicid.Encode(domain.IDPrefixWorkflow, w.WorkflowID), workflowStatusUnchanged, w.Current
		// A key that may not register changes no setting: the answer has the policy the workflow keeps.
		entry.VersionGonePolicy = string(w.VersionGone)
	}
}
