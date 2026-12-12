package store

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTRIG044_AdmissionLockKeyOfAProjectIsStableAndSpread(t *testing.T) {
	t.Parallel()

	project := uuid.Must(uuid.NewV7()).String()
	// Processes of different versions run side by side during a deploy, and they
	// must lock one project with one key, so the value is pinned.
	assert.Equal(t, AdmissionLockKey{Class: 3869418, Object: -1253302830}, ProjectAdmissionLockKey("00000000-0000-0000-0000-000000000001"))
	assert.Equal(t, ProjectAdmissionLockKey(project), ProjectAdmissionLockKey(strings.Clone(project)))

	// 200,000 keys of 64 bits: a clash has a chance of about 1e-9.
	seen := make(map[AdmissionLockKey]string, 200_000)
	for range 200_000 {
		id := uuid.Must(uuid.NewV7()).String()
		key := ProjectAdmissionLockKey(id)
		if other, clash := seen[key]; clash {
			require.FailNow(t, "two projects share an admission key", "%s and %s", id, other)
		}
		seen[key] = id
	}
}

func TestTRIG044_AdmissionLockKeysOrderIsTotal(t *testing.T) {
	t.Parallel()

	a := AdmissionLockKey{Class: -1, Object: 5}
	b := AdmissionLockKey{Class: -1, Object: -5}
	c := AdmissionLockKey{Class: 0, Object: -1}
	d := AdmissionLockKey{Class: 1, Object: 0}
	values := []int64{d.value(), c.value(), a.value(), b.value()}
	slices.Sort(values)
	assert.Equal(t, []int64{a.value(), b.value(), c.value(), d.value()}, values,
		"the class decides first, the object breaks ties, and a negative half does not borrow from the other")
}

func TestTRIG044_LockProjectsAdmissionTakesEachKeyOnceInKeyOrder(t *testing.T) {
	t.Parallel()

	projects := make([]string, 0, 12)
	for i := range 6 {
		id := fmt.Sprintf("project-%d", i)
		projects = append(projects, id, id)
	}

	var classes, objects []int32
	var statements []string
	tx := &mockDBTX{execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
		statements = append(statements, sql)
		classes, _ = args[0].([]int32)
		objects, _ = args[1].([]int32)
		return pgconn.CommandTag{}, nil
	}}
	require.NoError(t, LockProjectsAdmission(context.Background(), tx, projects))

	require.Len(t, statements, 1, "one statement takes every lock")
	require.Len(t, classes, 6, "a project named twice is locked once")
	values := make([]int64, len(classes))
	for i := range classes {
		values[i] = AdmissionLockKey{Class: classes[i], Object: objects[i]}.value()
	}
	assert.True(t, slices.IsSorted(values), "keys are taken in the order of their value, whatever order the projects came in")
}

func TestTRIG044_LockProjectsAdmissionWithOneProjectSendsAPair(t *testing.T) {
	t.Parallel()

	var args []any
	tx := &mockDBTX{execFn: func(_ context.Context, _ string, a ...any) (pgconn.CommandTag, error) {
		args = a
		return pgconn.CommandTag{}, nil
	}}
	require.NoError(t, LockProjectsAdmission(context.Background(), tx, []string{"p", "p"}))

	key := ProjectAdmissionLockKey("p")
	assert.Equal(t, []any{key.Class, key.Object}, args)

	require.NoError(t, LockProjectsAdmission(context.Background(), tx, nil), "nothing to lock")
}
