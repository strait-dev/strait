package rest

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/access"
	"strait/internal/bundle"
	"strait/internal/domain"
	"strait/internal/store"
)

// CheckBundleRequest is the body of a bundle check.
type CheckBundleRequest struct {
	Bundle string `json:"bundle" validate:"required" doc:"The bundle document, as YAML or JSON text. At most 1 MiB and 1000 resources. The whole request body is held to the body limit of the server too."`
}

// ApplyBundleRequest is the body of a bundle apply.
type ApplyBundleRequest struct {
	Bundle   string `json:"bundle" validate:"required" doc:"The bundle document, as YAML or JSON text. At most 1 MiB and 1000 resources. The whole request body is held to the body limit of the server too."`
	Checksum string `json:"checksum" validate:"required" doc:"The checksum of the check you read. The apply is refused when it would do anything else."`
}

// BundleResult is what a bundle would do to the project, or did to it.
type BundleResult struct {
	bundle.ImportResult

	Checksum string            `json:"checksum" doc:"Names this diff. Send it with the apply."`
	Applied  []AppliedResource `json:"applied,omitempty" doc:"What an apply wrote, in order. Absent from a check."`
}

// AppliedResource is one resource that an apply wrote.
type AppliedResource struct {
	ResourceType string            `json:"resource_type"`
	ID           string            `json:"id"`
	Slug         string            `json:"slug" doc:"For a webhook subscription, its URL without secrets."`
	Action       bundle.DiffAction `json:"action"`
}

type (
	CheckBundleInput  struct{ Body CheckBundleRequest }
	CheckBundleOutput struct{ Body BundleResult }
	ApplyBundleInput  struct{ Body ApplyBundleRequest }
	ApplyBundleOutput struct{ Body BundleResult }
)

func (s *Server) handleCheckBundle(ctx context.Context, input *CheckBundleInput) (*CheckBundleOutput, error) {
	desired, scope, err := s.openBundle(ctx, input.Body.Bundle, false)
	if err != nil {
		return nil, err
	}
	_, entries, err := s.diffBundle(ctx, scope, desired)
	if err != nil {
		return nil, err
	}
	checksum, err := s.bundleChecksum(scope, entries)
	if err != nil {
		return nil, err
	}
	return &CheckBundleOutput{Body: BundleResult{ImportResult: bundle.NewImportResult(entries, nil), Checksum: checksum}}, nil
}

func (s *Server) handleApplyBundle(ctx context.Context, input *ApplyBundleInput) (*ApplyBundleOutput, error) {
	desired, scope, err := s.openBundle(ctx, input.Body.Bundle, true)
	if err != nil {
		return nil, err
	}
	result, err := s.applyBundle(ctx, scope, desired, input.Body.Checksum)
	if err != nil {
		return nil, err
	}
	return &ApplyBundleOutput{Body: *result}, nil
}

// openBundle reads a bundle for the caller's project and refuses what can be refused without reading the
// project: a bundle over the limits or with a problem of its own, and a caller without the permissions.
func (s *Server) openBundle(ctx context.Context, document string, write bool) (*bundle.Bundle, store.ProjectScope, error) {
	var none store.ProjectScope
	if err := requireProjectWideScope(ctx, "a bundle"); err != nil {
		return nil, none, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, none, err
	}
	desired, err := bundle.UnmarshalYAML([]byte(document))
	if err != nil {
		return nil, none, bundleRefused(err)
	}
	if err := s.requireBundlePermissions(ctx, desired, write); err != nil {
		return nil, none, err
	}
	if err := s.completeBundle(desired); err != nil {
		return nil, none, err
	}
	return desired, scope, nil
}

// completeBundle writes the defaults of what the bundle leaves out, and refuses a problem of its own.
func (s *Server) completeBundle(desired *bundle.Bundle) error {
	desired.FillDefaults(bundle.Defaults{JobMaxAttempts: s.defaultJobMaxAttempts(), JobTimeoutSecs: s.defaultJobTimeoutSecs()})
	if err := bundle.Check(desired); err != nil {
		return bundleRefused(err)
	}
	return nil
}

// requireBundlePermissions asks for each kind of resource in the bundle what its own routes ask for. The
// permission has to hold for the whole project: a policy on one job or pipeline does not count.
func (s *Server) requireBundlePermissions(ctx context.Context, b *bundle.Bundle, write bool) error {
	resources := &b.Resources
	for _, kind := range []struct {
		held        bool
		read, write string
	}{
		{len(resources.Environments) > 0, domain.PermissionEnvironmentsRead, domain.PermissionEnvironmentsWrite},
		{len(resources.JobGroups)+len(resources.Jobs) > 0, domain.PermissionJobsRead, domain.PermissionJobsWrite},
		{len(resources.Pipelines) > 0, domain.PermissionPipelinesRead, domain.PermissionPipelinesWrite},
		{len(resources.WebhookSubscriptions) > 0, domain.PermissionWebhooksRead, domain.PermissionWebhooksWrite},
		{len(resources.Schedules) > 0, domain.PermissionSchedulesRead, domain.PermissionSchedulesWrite},
		// An import never writes a workflow.
		{len(resources.Workflows) > 0, domain.PermissionWorkflowsRead, ""},
	} {
		if !kind.held {
			continue
		}
		for _, permission := range []string{kind.read, kind.write} {
			if permission == "" || (permission == kind.write && !write) {
				continue
			}
			if err := s.authorizeContext(ctx, requestPermissions{s: s, fresh: write}, permission, access.Resource{}); err != nil {
				return accessError(err)
			}
		}
	}
	return nil
}

// diffBundle compares the bundle with the project as it is now.
func (s *Server) diffBundle(ctx context.Context, scope store.ProjectScope, desired *bundle.Bundle) (*store.ProjectConfig, []bundle.DiffEntry, error) {
	config, err := s.projectConfigStore().ReadProjectConfig(ctx, scope)
	if err != nil {
		return nil, nil, internalError("failed to read the project configuration", err)
	}
	current, err := bundle.Snapshot(bundle.ExportInput{
		ProjectID:     scope.ProjectID(),
		JobGroups:     config.JobGroups,
		Jobs:          config.Jobs,
		Pipelines:     config.Pipelines,
		Steps:         config.Steps,
		Environments:  config.Environments,
		Subscriptions: config.Subscriptions,
		Workflows:     config.Workflows,
		Schedules:     config.Schedules,
		JobIDToSlug:   lo.SliceToMap(config.Jobs, func(job domain.Job) (id, slug string) { return job.ID, job.Slug }),
	})
	if err != nil {
		// A row points at one that was deleted between two reads, or that is gone for good.
		return nil, nil, &typedAPIError{status: http.StatusConflict, cause: err, apiError: APIError{
			Code:    ErrorCodeConflict,
			Message: "the project changed while it was read, or one of its resources uses another that is gone: try again",
			Details: []string{err.Error()},
		}}
	}
	entries, err := bundle.Diff(desired, current)
	if _, invalid := errors.AsType[*bundle.InvalidError](err); invalid {
		return nil, nil, bundleRefused(err)
	}
	if err != nil {
		return nil, nil, internalError("failed to compare the bundle", err)
	}
	return config, entries, nil
}

// bundleRefused answers a document that is no bundle, or a bundle with problems.
func bundleRefused(err error) error {
	invalid, ok := errors.AsType[*bundle.InvalidError](err)
	if !ok {
		return huma.Error400BadRequest(err.Error())
	}
	return &typedAPIError{status: http.StatusUnprocessableEntity, apiError: APIError{
		Code:    ErrorCodeValidationFailed,
		Message: "the bundle has problems",
		Details: lo.Map(invalid.Problems, func(problem bundle.Problem, _ int) string { return problem.String() }),
	}}
}

func (s *Server) bundleChecksum(scope store.ProjectScope, diff []bundle.DiffEntry) (string, error) {
	key, err := s.bundleChecksumKey()
	if err != nil {
		return "", err
	}
	checksum, err := bundle.Checksum(key, scope.ProjectID(), diff)
	if err != nil {
		return "", internalError("failed to check the bundle", err)
	}
	return checksum, nil
}

// bundleChecksumKey is the key of every checksum this deployment makes. A new internal secret makes older
// checksums stale.
func (s *Server) bundleChecksumKey() ([]byte, error) {
	if s.config == nil || s.config.InternalSecret == "" {
		return nil, internalError("failed to check the bundle", errors.New("the internal secret is not set"))
	}
	key, err := hkdf.Key(sha256.New, []byte(s.config.InternalSecret), nil, "strait:v1:bundle-checksum", sha256.Size)
	if err != nil {
		return nil, internalError("failed to check the bundle", fmt.Errorf("derive checksum key: %w", err))
	}
	return key, nil
}
