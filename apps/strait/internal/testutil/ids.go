package testutil

import (
	"crypto/sha256"

	"github.com/google/uuid"
)

// ID returns a deterministic UUID string for label, so a test can name an id
// and still write a value that a uuid column accepts. The same label always
// gives the same id and different labels give different ids, which keeps
// cross-tenant tests meaningful.
//
// The version and variant bits mark a UUIDv7, but the timestamp bits come from
// the hash. A test that depends on the time order of ids must use uuid.NewV7.
//
// Ids that come from outside Strait (user, organization, and worker ids,
// external account ids, idempotency and event keys, version ids) are plain text
// and do not use this function.
func ID(label string) string {
	sum := sha256.Sum256([]byte(label))

	var id uuid.UUID
	copy(id[:], sum[:])
	id[6] = id[6]&0x0f | 0x70
	id[8] = id[8]&0x3f | 0x80

	return id.String()
}
