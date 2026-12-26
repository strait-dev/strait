package projects

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
)

// ErrInstanceNotEmpty refuses a development seed of a database that has an organization or a project.
var ErrInstanceNotEmpty = errors.New("the database has an organization or a project")

// developmentKeyLifetime is how long the key of a development seed lasts.
const developmentKeyLifetime = 365 * 24 * time.Hour

// DevelopmentSeed is what a development seed made. The ids are the public ids the API answers with, and APIKey is
// the raw key, which no other answer has.
type DevelopmentSeed struct {
	OrganizationID string
	ProjectID      string
	APIKey         string
}

// SeedStore is what a development seed writes through. Its context must carry a platform scope, since it reads
// every tenant to see that there is none.
type SeedStore interface {
	RunInTx(ctx context.Context, fn func(ctx context.Context, q *store.Queries) error) error
}

var _ SeedStore = (*store.Queries)(nil)

// SeedDevelopment creates an organization, a project with its standard environments and roles, and an API key with
// every project permission, in one transaction that first checks the database is empty. It refuses a database that
// is not with ErrInstanceNotEmpty, and then writes nothing. It is the store work of `strait seed-dev`, which checks
// STRAIT_ENV before it calls this.
func SeedDevelopment(ctx context.Context, db SeedStore, now time.Time) (DevelopmentSeed, error) {
	orgID, err := uuid.NewV7()
	if err != nil {
		return DevelopmentSeed{}, fmt.Errorf("make the organization id: %w", err)
	}
	// An organization is known by the reference of the sign-in service, which the API sends as it is. A seed has no
	// such service, so its reference is a public id of its own.
	orgRef, err := domain.EncodeID(domain.IDPrefixOrganization, orgID)
	if err != nil {
		return DevelopmentSeed{}, fmt.Errorf("make the organization id: %w", err)
	}
	rawKey, err := crypto.NewAPIKey()
	if err != nil {
		return DevelopmentSeed{}, err
	}
	expiresAt := now.Add(developmentKeyLifetime)
	project := &domain.Project{OrgID: orgRef, Name: "Development", Slug: "development"}
	err = db.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		empty, err := q.InstanceIsEmpty(ctx)
		if err != nil {
			return err
		}
		if !empty {
			return ErrInstanceNotEmpty
		}
		if _, err := q.ProvisionProject(ctx, project, nil); err != nil {
			return fmt.Errorf("create the project: %w", err)
		}
		key := &domain.APIKey{
			ProjectID: project.ID, Name: "development", KeyHash: crypto.HashAPIKey(rawKey),
			KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionAll}, ExpiresAt: &expiresAt,
		}
		if err := q.CreateAPIKey(ctx, key); err != nil {
			return fmt.Errorf("create the api key: %w", err)
		}
		return nil
	})
	if err != nil {
		return DevelopmentSeed{}, fmt.Errorf("seed the development instance: %w", err)
	}
	return DevelopmentSeed{
		OrganizationID: orgRef, ProjectID: publicid.Encode(domain.IDPrefixProject, project.ID), APIKey: rawKey,
	}, nil
}
