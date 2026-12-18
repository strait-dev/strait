//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// deployments are finalized deployments of one live project.
type deployments struct {
	q     *store.Queries
	scope store.ProjectScope
}

func newDeployments(t *testing.T, q *store.Queries) deployments {
	t.Helper()
	project := &domain.Project{ID: newID(), OrgID: newID(), Name: "Deployments"}
	require.NoError(t, q.CreateProject(context.Background(), project))
	return deployments{q: q, scope: scopedProject(project.ID)}
}

func (d deployments) make(t *testing.T, environment string, format domain.DeploymentManifestFormat) string {
	t.Helper()
	dep := newDeployment(d.scope.ProjectID(), environment, "node")
	dep.ManifestFormat = format
	require.NoError(t, d.q.CreateDeploymentVersion(context.Background(), dep))
	_, err := d.q.FinalizeDeploymentVersionScoped(context.Background(), d.scope, dep.ID, "", "op")
	require.NoError(t, err)
	return dep.ID
}

func (d deployments) promote(t *testing.T, id string) *domain.DeploymentVersion {
	t.Helper()
	dep, err := d.q.PromoteDeploymentVersionScoped(context.Background(), d.scope, id, d.get(t, id).Environment, "op")
	require.NoError(t, err)
	return dep
}

func (d deployments) rollback(t *testing.T, id string) *domain.DeploymentVersion {
	t.Helper()
	dep, err := d.q.RollbackDeploymentVersionScoped(context.Background(), d.scope, id, d.get(t, id).Environment, "op")
	require.NoError(t, err)
	return dep
}

func (d deployments) get(t *testing.T, id string) *domain.DeploymentVersion {
	t.Helper()
	dep, err := d.q.GetDeploymentVersionScoped(context.Background(), d.scope, id)
	require.NoError(t, err)
	return dep
}

// age sets when every deployment of the project, or the named ones, last changed.
func (d deployments) age(t *testing.T, ago time.Duration, ids ...string) {
	t.Helper()
	_, err := testDB.Pool.Exec(context.Background(), `UPDATE deployment_versions
		SET created_at = now() - interval '5 years', updated_at = now() - make_interval(secs => $2)
		WHERE project_id = $1 AND ($3::uuid[] IS NULL OR id = ANY($3))`, d.scope.ProjectID(), ago.Seconds(), ids)
	require.NoError(t, err)
}

func (d deployments) sweep(t *testing.T) {
	t.Helper()
	_, err := d.q.DeleteRetainedDeployments(context.Background(), d.scope, 100)
	require.NoError(t, err)
}

func (d deployments) kept(t *testing.T) []string {
	t.Helper()
	all, err := d.q.ListDeploymentVersionsScoped(context.Background(), d.scope, "", 100, nil)
	require.NoError(t, err)
	ids := make([]string, 0, len(all))
	for i := range all {
		ids = append(ids, all[i].ID)
	}
	return ids
}

func TestDeleteRetainedDeployments_BUN075(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	const bundle, plain = domain.DeploymentManifestBundle, domain.DeploymentManifestJSON

	t.Run("BUN-075 ninety days is the border", func(t *testing.T) {
		d := newDeployments(t, q)
		inside, past := d.make(t, "production", plain), d.make(t, "production", bundle)
		draft := newDeployment(d.scope.ProjectID(), "production", "node")
		require.NoError(t, q.CreateDeploymentVersion(ctx, draft))
		d.age(t, store.DeploymentRetention-time.Minute, inside)
		d.age(t, store.DeploymentRetention+time.Minute, past, draft.ID)

		projects, err := q.ListDeploymentRetentionProjects(ctx, store.NewSystemScope("test"))
		require.NoError(t, err)
		assert.Contains(t, projects, d.scope.ProjectID())
		d.sweep(t)

		assert.Equal(t, []string{inside}, d.kept(t))
		projects, err = q.ListDeploymentRetentionProjects(ctx, store.NewSystemScope("test"))
		require.NoError(t, err)
		assert.NotContains(t, projects, d.scope.ProjectID())
	})

	t.Run("BUN-075 a deployment replaced today stays, however old it is", func(t *testing.T) {
		d := newDeployments(t, q)
		first, second, third := d.make(t, "production", plain), d.make(t, "production", plain), d.make(t, "production", plain)
		d.promote(t, first)
		d.age(t, 2*store.DeploymentRetention)
		d.promote(t, second)
		d.promote(t, third)

		d.sweep(t)

		assert.ElementsMatch(t, []string{first, second, third}, d.kept(t))
	})

	t.Run("BUN-075 the active one of each label and the one its rollback goes to stay", func(t *testing.T) {
		d := newDeployments(t, q)
		var want []string
		for _, label := range []string{"production", "staging"} {
			oldest, before, active := d.make(t, label, plain), d.make(t, label, plain), d.make(t, label, plain)
			for _, id := range []string{oldest, before, active} {
				d.promote(t, id)
			}
			want = append(want, before, active)
		}
		d.age(t, 2*store.DeploymentRetention)

		d.sweep(t)

		assert.ElementsMatch(t, want, d.kept(t))
	})

	t.Run("BUN-075 a chain of rollbacks walks back and always keeps its next step", func(t *testing.T) {
		d := newDeployments(t, q)
		ids := make([]string, 4)
		for i := range ids {
			ids[i] = d.make(t, "production", bundle)
			d.promote(t, ids[i])
		}
		for at := 3; at > 0; at-- {
			target := d.get(t, ids[at]).ReplacedDeployment
			require.Equal(t, ids[at-1], target)
			d.age(t, 2*store.DeploymentRetention, ids[at], ids[at-1])
			d.sweep(t)
			require.Contains(t, d.kept(t), target)

			back := d.rollback(t, target)
			assert.Equal(t, ids[at], back.RollbackFromDeployment)
		}
		d.age(t, 2*store.DeploymentRetention)
		d.sweep(t)
		assert.ElementsMatch(t, []string{ids[0], ids[1]}, d.kept(t), "the active one and the one it was rolled back from")
	})

	t.Run("BUN-075 a name of a deleted deployment is cleared", func(t *testing.T) {
		d := newDeployments(t, q)
		a, b, c := d.make(t, "production", plain), d.make(t, "production", plain), d.make(t, "production", plain)
		for _, id := range []string{a, b, c} {
			d.promote(t, id)
		}
		d.age(t, 2*store.DeploymentRetention)
		d.sweep(t)
		assert.Empty(t, d.get(t, b).ReplacedDeployment)
		assert.Equal(t, b, d.get(t, c).ReplacedDeployment)
	})

	t.Run("BUN-075 another project and a deleted project are not touched", func(t *testing.T) {
		d, other, deleted := newDeployments(t, q), newDeployments(t, q), newDeployments(t, q)
		for _, each := range []deployments{d, other, deleted} {
			each.make(t, "production", plain)
			each.age(t, 2*store.DeploymentRetention)
		}
		_, err := testDB.Pool.Exec(ctx, `UPDATE projects SET deleted_at = now() WHERE id = $1`, deleted.scope.ProjectID())
		require.NoError(t, err)

		projects, err := q.ListDeploymentRetentionProjects(ctx, store.NewSystemScope("test"))
		require.NoError(t, err)
		assert.NotContains(t, projects, deleted.scope.ProjectID())
		d.sweep(t)
		deleted.sweep(t)

		count := func(of deployments) (n int) {
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM deployment_versions WHERE project_id = $1`, of.scope.ProjectID()).Scan(&n))
			return n
		}
		assert.Equal(t, []int{0, 1, 1}, []int{count(d), count(other), count(deleted)})
	})

	t.Run("BUN-075 a pass deletes no more than its limit, the oldest first", func(t *testing.T) {
		d := newDeployments(t, q)
		ids := []string{d.make(t, "production", plain), d.make(t, "production", plain), d.make(t, "production", plain)}
		for i, id := range ids {
			d.age(t, store.DeploymentRetention+time.Duration(3-i)*time.Hour, id)
		}
		n, err := q.DeleteRetainedDeployments(ctx, d.scope, 2)
		require.NoError(t, err)
		assert.EqualValues(t, 2, n)
		assert.Equal(t, ids[2:], d.kept(t))
	})
}

func TestFinalizeDeploymentChecksum_BUN068(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	d := newDeployments(t, q)
	create := func(manifest string) *domain.DeploymentVersion {
		dep := newDeployment(d.scope.ProjectID(), "production", "node")
		dep.Manifest, dep.ManifestChecksum = json.RawMessage(manifest), "sha256:from-the-caller"
		require.NoError(t, q.CreateDeploymentVersion(ctx, dep))
		return dep
	}

	t.Run("BUN-068 the server makes the checksum, the same for one content", func(t *testing.T) {
		one := create(`{"b": {"z": 9007199254740993, "a": "<é>"}, "a": 1.50}`)
		two := create(`{"a":1.50,"b":{"a":"<\u00e9>","z":9007199254740993}}`)
		assert.Regexp(t, `^sha256:[0-9a-f]{64}$`, one.ManifestChecksum)
		assert.Equal(t, one.ManifestChecksum, two.ManifestChecksum)
		assert.NotEqual(t, one.ManifestChecksum, create(`{"a":1.50}`).ManifestChecksum)
		assert.Equal(t, "sha256:test", d.get(t, one.ID).Checksum, "the caller's own checksum is kept as it is")
	})

	t.Run("BUN-068 another checksum leaves the draft as it was", func(t *testing.T) {
		dep := create(`{"jobs":2}`)
		before := d.get(t, dep.ID)
		_, err := q.FinalizeDeploymentVersionScoped(ctx, d.scope, dep.ID, create(`{"jobs":3}`).ManifestChecksum, "op")
		require.ErrorIs(t, err, store.ErrDeploymentManifestMismatch)
		assert.Equal(t, before, d.get(t, dep.ID))

		finalized, err := q.FinalizeDeploymentVersionScoped(ctx, d.scope, dep.ID, dep.ManifestChecksum, "op")
		require.NoError(t, err)
		assert.Equal(t, domain.DeploymentVersionStatusFinalized, finalized.Status)
	})

	t.Run("BUN-068 a deployment from before the column gives the checksum a new one would have", func(t *testing.T) {
		dep := create(`{"b": {"z": 9007199254740993, "a": "<é>"}, "a": 1.50}`)
		_, err := testDB.Pool.Exec(ctx, `UPDATE deployment_versions SET manifest_checksum = '' WHERE id = $1`, dep.ID)
		require.NoError(t, err)
		assert.Equal(t, dep.ManifestChecksum, d.get(t, dep.ID).ManifestChecksum)
		_, err = q.FinalizeDeploymentVersionScoped(ctx, d.scope, dep.ID, dep.ManifestChecksum, "op")
		require.NoError(t, err)
	})

	t.Run("BUN-068 a deployment of another project is not found", func(t *testing.T) {
		dep := create(`{"jobs":2}`)
		_, err := q.FinalizeDeploymentVersionScoped(ctx, newDeployments(t, q).scope, dep.ID, dep.ManifestChecksum, "op")
		require.ErrorIs(t, err, store.ErrDeploymentVersionNotFound)
	})
}

func TestPromoteDeploymentNames_BUN076(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	const bundle, plain = domain.DeploymentManifestBundle, domain.DeploymentManifestJSON

	t.Run("BUN-076 promotes that meet lose no name of a replaced deployment", func(t *testing.T) {
		d := newDeployments(t, q)
		const n = 6
		ids := make([]string, n)
		for i := range ids {
			ids[i] = d.make(t, "production", bundle)
		}
		group := tasks.New(t)
		errs := make([]error, n)
		for i, id := range ids {
			group.Go(func() { _, errs[i] = q.PromoteDeploymentVersionScoped(ctx, d.scope, id, "production", "op") })
		}
		group.Wait()

		active := ""
		for i, id := range ids {
			require.NoError(t, errs[i])
			if d.get(t, id).PromotedAt != nil {
				require.Empty(t, active, "one deployment is active")
				active = id
			}
		}
		var chain []string
		for id := active; id != ""; id = d.get(t, id).ReplacedDeployment {
			require.NotContains(t, chain, id)
			chain = append(chain, id)
		}
		assert.ElementsMatch(t, ids, chain, "the names lead from the active one through every one it replaced")
	})

	t.Run("BUN-076 a promote of the active one keeps the name", func(t *testing.T) {
		d := newDeployments(t, q)
		a, b := d.make(t, "production", bundle), d.make(t, "production", bundle)
		d.promote(t, a)
		d.promote(t, b)
		assert.Equal(t, a, d.promote(t, b).ReplacedDeployment)
	})

	t.Run("BUN-076 one label at a time has an active bundle", func(t *testing.T) {
		d := newDeployments(t, q)
		production, staging := d.make(t, "production", bundle), d.make(t, "staging", bundle)
		d.promote(t, production)

		_, err := q.PromoteDeploymentVersionScoped(ctx, d.scope, staging, "staging", "op")
		taken := &store.DeploymentLabelTakenError{}
		require.ErrorAs(t, err, &taken)
		assert.Equal(t, "production", taken.Environment)
		_, err = q.RollbackDeploymentVersionScoped(ctx, d.scope, staging, "staging", "op")
		require.ErrorAs(t, err, &taken)
		assert.Nil(t, d.get(t, staging).PromotedAt)
		assert.NotNil(t, d.get(t, production).PromotedAt)

		d.promote(t, d.make(t, "staging", plain))
		d.promote(t, d.make(t, "production", plain))
		d.promote(t, staging)
		_, err = q.PromoteDeploymentVersionScoped(ctx, d.scope, production, "production", "op")
		require.ErrorAs(t, err, &taken)
		assert.Equal(t, "staging", taken.Environment, "the project moved to the other label")

		other := newDeployments(t, q)
		other.promote(t, other.make(t, "qa", bundle))
	})

	t.Run("BUN-076 two labels that meet: one of them wins", func(t *testing.T) {
		for range 5 {
			d := newDeployments(t, q)
			labels := []string{"production", "staging"}
			ids := []string{d.make(t, labels[0], bundle), d.make(t, labels[1], bundle)}
			errs := make([]error, 2)
			group := tasks.New(t)
			for i := range ids {
				group.Go(func() { _, errs[i] = q.PromoteDeploymentVersionScoped(ctx, d.scope, ids[i], labels[i], "op") })
			}
			group.Wait()
			won, lost := 0, 1
			if errs[0] != nil {
				won, lost = 1, 0
			}
			require.NoError(t, errs[won])
			taken := &store.DeploymentLabelTakenError{}
			require.ErrorAs(t, errs[lost], &taken)
			assert.Equal(t, labels[won], taken.Environment)
		}
	})
}
