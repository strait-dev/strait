package projects

import (
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// Typed failures of the Service. An error from the Service matches the sentinel
// here with errors.Is, and still matches the store error that caused it.
// ErrSealUnavailable and ErrOpenUnavailable are the sealing failures.
var (
	ErrProjectNotFound              = errors.New("projects: project not found")
	ErrProjectSuspended             = errors.New("projects: project is suspended")
	ErrActiveRuns                   = errors.New("projects: project has active runs")
	ErrEnvironmentNotFound          = errors.New("projects: environment not found")
	ErrSlugTaken                    = errors.New("projects: slug is taken")
	ErrLimitReached                 = errors.New("projects: limit reached")
	ErrStandardEnvironmentProtected = errors.New("projects: standard environment is protected")
	ErrEnvironmentInUse             = errors.New("projects: environment is in use")
	ErrParentCycle                  = errors.New("projects: environment parent makes a cycle")
	ErrParentDepthExceeded          = errors.New("projects: environment inheritance is too deep")
	ErrSecretNotFound               = errors.New("projects: secret not found")
	ErrSecretExists                 = errors.New("projects: secret already exists")
	ErrNotOrgMember                 = errors.New("projects: user is not in the organization")
	ErrMembersOutdated              = errors.New("projects: a newer change of the organization's members was applied")
	ErrMembersReadAt                = errors.New("projects: the time the members were read is missing or in the future")
	ErrConnectionNotFound           = errors.New("projects: connection not found")
	ErrConnectionExists             = errors.New("projects: connection already exists")
	ErrConnectionRevoked            = errors.New("projects: connection is revoked")
	ErrInvalidSettings              = domain.ErrInvalidProjectSettings
)

// storeFailures pairs each store error with the Service error it means.
var storeFailures = []struct{ cause, typed error }{
	{store.ErrProjectNotFound, ErrProjectNotFound},
	{store.ErrProjectDeleted, ErrProjectNotFound},
	{store.ErrProjectActiveRuns, ErrActiveRuns},
	{store.ErrProjectSlugTaken, ErrSlugTaken},
	{store.ErrEnvironmentSlugTaken, ErrSlugTaken},
	{store.ErrEnvironmentNotFound, ErrEnvironmentNotFound},
	{store.ErrEnvironmentParentNotFound, ErrEnvironmentNotFound},
	{store.ErrEnvironmentLimitExceeded, ErrLimitReached},
	{store.ErrStandardEnvironment, ErrStandardEnvironmentProtected},
	{store.ErrEnvironmentHasChildren, ErrEnvironmentInUse},
	{store.ErrEnvironmentInUse, ErrEnvironmentInUse},
	{store.ErrEnvironmentParentCycle, ErrParentCycle},
	{store.ErrEnvironmentParentDepth, ErrParentDepthExceeded},
	{store.ErrJobSecretNotFound, ErrSecretNotFound},
	{store.ErrJobSecretExists, ErrSecretExists},
	{store.ErrNotOrgMember, ErrNotOrgMember},
	{store.ErrOrgMembersOutdated, ErrMembersOutdated},
	{store.ErrOrgMembersReadAt, ErrMembersReadAt},
	{store.ErrConnectionNotFound, ErrConnectionNotFound},
	{store.ErrConnectionExists, ErrConnectionExists},
	{store.ErrConnectionRevoked, ErrConnectionRevoked},
}

// typed adds the Service error a store error means.
func typed(err error) error {
	if err == nil {
		return nil
	}
	for _, f := range storeFailures {
		if errors.Is(err, f.cause) {
			return fmt.Errorf("%w: %w", f.typed, err)
		}
	}
	return err
}

// typedWrite is typed for a call that seals a value.
func typedWrite(err error) error {
	if errors.Is(err, store.ErrSealerNotConfigured) {
		return fmt.Errorf("%w: %w", ErrSealUnavailable, err)
	}
	return typed(err)
}

// typedRead is typed for a call that opens a value.
func typedRead(err error) error {
	if errors.Is(err, store.ErrSealerNotConfigured) {
		return fmt.Errorf("%w: %w", ErrOpenUnavailable, err)
	}
	return typed(err)
}
