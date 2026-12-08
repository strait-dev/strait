//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

const testEncKey = "test-encryption-key-32bytes!!!!"

// TestRotateAuditSigningKey_EmitsAnchor asserts that rotation appends one
// audit.key_rotated entry under the new epoch that names the key it brought in.
func TestRotateAuditSigningKey_EmitsAnchor(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey("test-encryption-key-32bytes!!!!")
	key, _ := store.DeriveAuditSigningKey("rotate-anchor-secret")
	q.SetAuditSigningKey(key)

	projectID := testutil.ID("proj-rotate-anchor")
	insertTestChain(ctx, t, q, projectID, 3)

	newEpoch, err := q.RotateAuditSigningKey(ctx, projectID, "actor-rotator")
	require.NoError(t, err)
	assert.EqualValues(t, 1, newEpoch)

	events, err := q.ListAuditEventsScoped(ctx, scopedProject(projectID), "", "", "", 1000, nil, nil, nil, true)
	require.NoError(t, err)

	var anchors []domain.AuditEvent
	for _, ev := range events {
		if ev.Action == domain.AuditActionKeyRotated {
			anchors = append(anchors, ev)
		}
	}
	require.Len(t, anchors,

		1)

	a := anchors[0]
	assert.Equal(t, "audit_signing_key", a.ResourceType)
	assert.Equal(t, "epoch-1", a.ResourceID)
	assert.EqualValues(t, 1, a.RotationEpoch)

	var details map[string]any
	require.NoError(t, json.
		Unmarshal(a.Details,
			&details))

	if got, want := details["previous_epoch"], float64(0); got != want {
		assert.Failf(t, "test failure",

			"previous_epoch = %v, want %v", got, want)
	}
	if got, want := details["new_epoch"], float64(1); got != want {
		assert.Failf(t, "test failure",

			"new_epoch = %v, want %v", got, want)
	}
	if got, want := details["rotated_by"], "actor-rotator"; got != want {
		assert.Failf(t, "test failure",

			"rotated_by = %v, want %v", got, want)
	}
}

// TestVerifyAuditChain_AcceptsAnchorBoundary seeds 5 events in epoch 0,
// rotates the signing key, then seeds 5 events in epoch 1. VerifyAuditChain
// must succeed and span both epochs.
func TestVerifyAuditChain_AcceptsAnchorBoundary(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey("test-encryption-key-32bytes!!!!")
	key, _ := store.DeriveAuditSigningKey("rotate-boundary-secret")
	q.SetAuditSigningKey(key)

	projectID := testutil.ID("proj-rotate-boundary")

	// Epoch 0: 5 events.
	insertTestChain(ctx, t, q, projectID, 5)

	// Rotate → anchor row under epoch 1.
	newEpoch, err := q.RotateAuditSigningKey(ctx, projectID, "actor-boundary")
	require.NoError(t, err)
	require.EqualValues(t, 1, newEpoch)

	// Epoch 1: 5 more events. The append must assign the current
	// rotation epoch automatically; callers should not need to know the
	// current per-project signing epoch.
	for range 5 {
		ev := &domain.AuditEvent{
			ProjectID:    projectID,
			ActorID:      "actor",
			ActorType:    "user",
			Action:       domain.AuditActionJobCreated,
			ResourceType: "job",
			ResourceID:   testutil.ID("post-rotation"),
			Details:      json.RawMessage(`{"post":true}`),
		}
		require.NoError(t, q.AppendAuditEvents(ctx, ev))
		require.EqualValues(t, 1, ev.
			RotationEpoch,
		)

	}

	result, err := q.VerifyAuditChain(ctx, projectID)
	require.NoError(t, err)
	require.True(t, result.
		Valid,
	)
	assert.EqualValues(t, 11, result.
		EventsChecked,
	)

	// 5 pre + 1 anchor + 5 post = 11.

}

func TestVerifyAuditChain_MissingNonzeroEpochKeyFailsClosed(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey("test-encryption-key-32bytes!!!!")
	key, _ := store.DeriveAuditSigningKey("missing-epoch-key-secret")
	q.SetAuditSigningKey(key)

	projectID := testutil.ID("proj-missing-epoch-key")
	insertTestChain(ctx, t, q, projectID, 2)
	if _, err := q.RotateAuditSigningKey(ctx, projectID, "actor-rotator"); err != nil {
		require.Failf(t, "test failure",

			"RotateAuditSigningKey: %v", err)
	}

	if _, err := testDB.Pool.Exec(ctx, `
		DELETE FROM audit_signing_keys
		WHERE project_id = $1 AND rotation_epoch = 1
	`, projectID); err != nil {
		require.Failf(t, "test failure",

			"delete epoch key: %v", err)
	}

	_, err := q.VerifyAuditChain(ctx, projectID)
	require.Error(t, err)

	if got := err.Error(); !strings.Contains(got, "no stored signing key for epoch 1") {
		require.Failf(t, "test failure",

			"VerifyAuditChain error = %v, want missing epoch key", err)
	}
}

// TestVerifyAuditChain_ForgedAnchor_Fails asserts that a rotation entry written
// without the signing key is detected by its signature.
func TestVerifyAuditChain_ForgedAnchor_Fails(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey("test-encryption-key-32bytes!!!!")
	key, _ := store.DeriveAuditSigningKey("rotate-forge-secret")
	q.SetAuditSigningKey(key)

	projectID := testutil.ID("proj-rotate-forge")
	insertTestChain(ctx, t, q, projectID, 3)

	if _, err := q.RotateAuditSigningKey(ctx, projectID, "actor-forge"); err != nil {
		require.Failf(t, "test failure",

			"RotateAuditSigningKey: %v", err)
	}

	// Rewrite the rotation entry's signature, as a writer without the key would.
	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE record_entries
		SET signature = '00000000000000000000000000000000000000000000000000000000deadbeef'
		WHERE project_id = $1 AND action = 'audit.key_rotated'
	`, projectID); err != nil {
		require.Failf(t, "test failure",

			"tamper anchor signature: %v", err)
	}

	result, err := q.VerifyAuditChain(ctx, projectID)
	require.NoError(t, err)
	require.False(t, result.
		Valid)
	assert.NotEqual(t, "",
		result.
			BrokenAtID,
	)

}

// TestRotateAuditSigningKey_SerializedUnderContention asserts that two
// concurrent rotations complete without corrupting the chain and produce
// strictly monotonically-increasing epochs.
func TestRotateAuditSigningKey_SerializedUnderContention(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey("test-encryption-key-32bytes!!!!")
	key, _ := store.DeriveAuditSigningKey("rotate-contention-secret")
	q.SetAuditSigningKey(key)

	projectID := testutil.ID("proj-rotate-contention")
	insertTestChain(ctx, t, q, projectID, 2)

	var (
		wg     conc.WaitGroup
		mu     sync.Mutex
		epochs []int
		errs   []error
	)
	for range 2 {
		wg.Go(func() {
			e, err := q.RotateAuditSigningKey(ctx, projectID, "actor-contention")
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			epochs = append(epochs, e)
		})
	}
	wg.Wait()
	require.LessOrEqual(t,
		len(errs),
		0)
	require.Len(t, epochs,
		2,
	)
	assert.NotEqual(t, epochs[1], epochs[0])

	// Chain must still verify.
	result, err := q.VerifyAuditChain(ctx, projectID)
	require.NoError(t, err)
	require.True(t, result.
		Valid,
	)

}

// TestRotateAuditSigningKey_UniqueAnchorPerEpoch_Integration drives 50
// concurrent rotations against one project. The head row lock serializes them,
// so every rotation gets its own epoch and none fails.
func TestRotateAuditSigningKey_UniqueAnchorPerEpoch_Integration(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey(testEncKey)
	key, _ := store.DeriveAuditSigningKey("rotate-unique-secret")
	q.SetAuditSigningKey(key)

	projectID := testutil.ID("proj-rotate-unique")
	insertTestChain(ctx, t, q, projectID, 2)

	const n = 50
	var (
		wg     conc.WaitGroup
		mu     sync.Mutex
		epochs = make([]int, 0, n)
		errs   = make([]error, 0)
	)
	for range n {
		wg.Go(func() {
			e, err := q.RotateAuditSigningKey(ctx, projectID, "actor-heavy")
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			epochs = append(epochs, e)
		})
	}
	wg.Wait()
	require.LessOrEqual(t,
		len(errs),
		0)
	require.Len(t, epochs,
		n,
	)

	seen := make(map[int]struct{}, n)
	minEpoch, maxEpoch := epochs[0], epochs[0]
	for _, e := range epochs {
		if _, dup := seen[e]; dup {
			assert.Failf(t, "test failure",

				"duplicate epoch %d", e)
		}
		seen[e] = struct{}{}
		if e < minEpoch {
			minEpoch = e
		}
		if e > maxEpoch {
			maxEpoch = e
		}
	}
	assert.False(t, minEpoch !=
		1 ||
		maxEpoch !=
			n)

	// Every rotation entry verifies under its own epoch's stored key.
	result, err := q.VerifyAuditChain(ctx, projectID)
	require.NoError(t, err)
	require.True(t, result.
		Valid,
	)

}

// TestVerifyAuditChain_RealPerEpochKeys asserts that entries verify under the
// key stored for their epoch: changing the configured root afterwards does not
// affect a chain whose keys are stored.
func TestVerifyAuditChain_RealPerEpochKeys(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey(testEncKey)
	rootKey, err := store.DeriveAuditSigningKey("per-epoch-secret")
	require.NoError(t, err)
	q.SetAuditSigningKey(rootKey)

	projectID := testutil.ID("proj-per-epoch")
	insertTestChain(ctx, t, q, projectID, 3)
	_, err = q.RotateAuditSigningKey(ctx, projectID, "actor")
	require.NoError(t, err)
	insertTestChain(ctx, t, q, projectID, 3)

	otherRoot, err := store.DeriveAuditSigningKey("another-secret")
	require.NoError(t, err)
	verifier := mustStore(t)
	verifier.SetSecretEncryptionKey(testEncKey)
	verifier.SetAuditSigningKey(otherRoot)

	result, err := verifier.VerifyAuditChain(ctx, projectID)
	require.NoError(t, err)
	require.True(t, result.Valid, result.Error)
	assert.EqualValues(t, 7, result.EventsChecked)
}

// TestVerifyAuditChain_WrongEpochKey_Fails corrupts the stored key
// material for epoch 1 and asserts that verification fails at the first
// epoch-1 row (the anchor) because the recomputed HMAC no longer matches.
func TestVerifyAuditChain_WrongEpochKey_Fails(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey(testEncKey)
	globalKey, _ := store.DeriveAuditSigningKey("wrong-epoch-secret")
	q.SetAuditSigningKey(globalKey)

	projectID := testutil.ID("proj-wrong-epoch")
	insertTestChain(ctx, t, q, projectID, 2)

	if _, err := q.RotateAuditSigningKey(ctx, projectID, "actor"); err != nil {
		require.Failf(t, "test failure",

			"rotate: %v", err)
	}

	// Overwrite the stored epoch-1 key material with garbage bytes.
	// AES-GCM decryption will fail the auth tag check and return an
	// error, which VerifyAuditChain surfaces — a distinct negative
	// outcome from "signature mismatch". Both outcomes prove the
	// verifier consulted the stored per-epoch key.
	garbage := []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE audit_signing_keys
		SET key_material = $1
		WHERE project_id = $2 AND rotation_epoch = 1
	`, garbage, projectID); err != nil {
		require.Failf(t, "test failure",

			"overwrite key_material: %v", err)
	}

	result, verr := q.VerifyAuditChain(ctx, projectID)
	require.False(t, verr ==

		nil && result.
		Valid,
	)

	// Either the decrypt fails (returned as error) or the HMAC check
	// fails (returned with result.Valid=false). Both are acceptable
	// negative outcomes — they prove the verifier actually consults the
	// per-epoch stored key.

}

// TestRotateAuditSigningKey_StoresDistinctKeyPerEpoch asserts that two
// rotations produce two distinct rows in audit_signing_keys with
// different key_material.
func TestRotateAuditSigningKey_StoresDistinctKeyPerEpoch(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey(testEncKey)
	globalKey, _ := store.DeriveAuditSigningKey("distinct-secret")
	q.SetAuditSigningKey(globalKey)

	projectID := testutil.ID("proj-distinct")
	insertTestChain(ctx, t, q, projectID, 1)

	for i := range 2 {
		if _, err := q.RotateAuditSigningKey(ctx, projectID, "actor"); err != nil {
			require.Failf(t, "test failure",

				"rotate %d: %v", i, err)
		}
	}

	k1, err := q.GetAuditSigningKey(ctx, projectID, 1)
	require.False(t, err !=

		nil || k1 ==
		nil)

	k2, err := q.GetAuditSigningKey(ctx, projectID, 2)
	require.False(t, err !=

		nil || k2 ==
		nil)
	assert.False(t, len(k1) !=
		32 ||
		len(k2) !=
			32)

	same := true
	for i := range k1 {
		if k1[i] != k2[i] {
			same = false
			break
		}
	}
	assert.False(t, same)

	// Expected rows: 3.
	//   - epoch 0: bootstrapped by the first insertTestChain append
	//     call via resolveSigningKeyForEpoch (caveat-1 fix — signer and
	//     verifier must agree on a stable per-epoch key even before any
	//     rotation has occurred).
	//   - epoch 1: written explicitly by the first RotateAuditSigningKey.
	//   - epoch 2: written explicitly by the second RotateAuditSigningKey.
	var count int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT COUNT(*) FROM audit_signing_keys WHERE project_id = $1
	`,

		projectID).Scan(
		&count))
	assert.EqualValues(t, 3, count)

}

// TestBootstrapKey_PerProjectUniqueness asserts that the per-epoch key
// persisted on first write for a project is derived per-(project, epoch)
// projects must bootstrap to two distinct key_material blobs even when
// they share the same global signing key, proving cross-tenant isolation
// of HMAC signing material.
func TestBootstrapKey_PerProjectUniqueness(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey(testEncKey)
	globalKey, _ := store.DeriveAuditSigningKey("bootstrap-uniqueness-secret")
	q.SetAuditSigningKey(globalKey)

	projectA := testutil.ID("proj-bootstrap-a")
	projectB := testutil.ID("proj-bootstrap-b")
	insertTestChain(ctx, t, q, projectA, 1)
	insertTestChain(ctx, t, q, projectB, 1)

	keyA, err := q.GetAuditSigningKey(ctx, projectA, 0)
	require.False(t, err !=

		nil || keyA ==
		nil)

	keyB, err := q.GetAuditSigningKey(ctx, projectB, 0)
	require.False(t, err !=

		nil || keyB ==
		nil)
	require.False(t, len(keyA) != 32 ||
		len(keyB) != 32)

	identical := true
	for i := range keyA {
		if keyA[i] != keyB[i] {
			identical = false
			break
		}
	}
	require.False(t, identical)

	// Both must differ from the global in-memory signing key too.
	sameAsGlobalA := true
	for i := range keyA {
		if keyA[i] != globalKey[i] {
			sameAsGlobalA = false
			break
		}
	}
	require.False(t, sameAsGlobalA)

}

func TestAuditEpochKeys_DeriveFromAuditSigningRootNotEnvelopeKey(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	projectID := testutil.ID("proj-audit-root-separation")
	envelopeKey := testEncKey

	qA := mustStore(t)
	qA.SetSecretEncryptionKey(envelopeKey)
	auditRootA, _ := store.DeriveAuditSigningKey("audit-root-a")
	qA.SetAuditSigningKey(auditRootA)
	insertTestChain(ctx, t, qA, projectID, 1)
	keyA, err := qA.GetAuditSigningKey(ctx, projectID, 0)
	require.False(t, err !=

		nil || keyA ==
		nil)

	mustClean(t, ctx)
	qB := mustStore(t)
	qB.SetSecretEncryptionKey(envelopeKey)
	auditRootB, _ := store.DeriveAuditSigningKey("audit-root-b")
	qB.SetAuditSigningKey(auditRootB)
	insertTestChain(ctx, t, qB, projectID, 1)
	keyB, err := qB.GetAuditSigningKey(ctx, projectID, 0)
	require.False(t, err !=

		nil || keyB ==
		nil)
	require.NotEqual(t, string(keyB),
		string(keyA))

	expectedA, err := store.DeriveAuditSigningKeyForEpochFromRoot(auditRootA, projectID, 0)
	require.NoError(t, err)
	require.Equal(t, string(
		expectedA,
	), string(keyA))

}

func TestAuditSigningKeyDecryptsWithOldEnvelopeKey(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	projectID := testutil.ID("proj-audit-old-envelope")
	oldQ := mustStore(t)
	oldQ.SetSecretEncryptionKey("old-audit-envelope-key")
	auditRoot, _ := store.DeriveAuditSigningKey("audit-root-old-envelope")
	oldQ.SetAuditSigningKey(auditRoot)
	insertTestChain(ctx, t, oldQ, projectID, 1)

	newQ := mustStore(t)
	newQ.SetSecretEncryptionKey("new-audit-envelope-key")
	newQ.SetOldSecretEncryptionKeys([]string{"old-audit-envelope-key"})
	newQ.SetAuditSigningKey(auditRoot)

	key, err := newQ.GetAuditSigningKey(ctx, projectID, 0)
	require.NoError(t, err)
	require.NotEmpty(t, key)

	withoutOld := mustStore(t)
	withoutOld.SetSecretEncryptionKey("new-audit-envelope-key")
	withoutOld.SetAuditSigningKey(auditRoot)
	if _, err := withoutOld.GetAuditSigningKey(ctx, projectID, 0); err == nil {
		require.Fail(t,

			"GetAuditSigningKey(without old envelope) error = nil, want decrypt failure")
	}
}

// TestRotateAuditSigningKey_WritesCreatedBy asserts that the key row names the
// actor too, so the evidence survives a trimmed rotation entry.
func TestRotateAuditSigningKey_WritesCreatedBy(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	q := mustStore(t)
	q.SetSecretEncryptionKey(testEncKey)
	key, _ := store.DeriveAuditSigningKey("created-by-secret")
	q.SetAuditSigningKey(key)

	projectID := testutil.ID("proj-created-by")
	insertTestChain(ctx, t, q, projectID, 1)

	if _, err := q.RotateAuditSigningKey(ctx, projectID, "actor-rotator-42"); err != nil {
		require.Failf(t, "test failure",

			"RotateAuditSigningKey: %v", err)
	}

	var createdBy *string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT created_by FROM audit_signing_keys
		WHERE project_id = $1 AND rotation_epoch = 1
	`,

		projectID).Scan(
		&createdBy))
	require.NotNil(t, createdBy)
	assert.Equal(t, "actor-rotator-42",

		*createdBy,
	)

}

// TestStoreAuditSigningKey_RejectsTooShortMaterial: material shorter than an
// AES-GCM nonce and tag can only come from a write that skipped encryption, and
// the database refuses it.
func TestStoreAuditSigningKey_RejectsTooShortMaterial(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	// Insert a direct short row via SQL to bypass the encrypt helper —
	// the CHECK must still fire.
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO audit_signing_keys (project_id, rotation_epoch, key_material)
		VALUES ($1, $2, $3)
	`, testutil.ID("proj-short-key"), 1, []byte{0x00, 0x01, 0x02, 0x03})
	require.Error(t, err)
	assert.True(t, strings.Contains(err.
		Error(),
		"audit_signing_keys_key_material_length",
	))

}
