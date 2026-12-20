package rest

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// REST-539: the audit entry of an environment edit names every field the edit sets, the key that wraps its data keys
// among them.
func TestREST539_TheAuditNamesAChangedWrappingKey(t *testing.T) {
	t.Parallel()
	changed := changedEnvironmentFields(&UpdateEnvironmentRequest{
		Name: new("production"), KMSKeyARN: new("arn:aws:kms:us-east-1:111122223333:key/example"),
	})
	assert.Equal(t, []string{"name", "kms_key_arn"}, changed)
}
