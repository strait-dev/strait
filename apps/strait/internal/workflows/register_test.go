package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// unitService has a store with no database: a refusal that touches it fails the test with a panic
// or an error that is not a refusal.
func unitService(t *testing.T, checkURL func(context.Context, string) error) *Service {
	t.Helper()
	service, err := New(Config{Store: store.New(nil), CheckURL: checkURL})
	require.NoError(t, err)
	return service
}

func allowAll(context.Context, string) error { return nil }

func validRequest() *RegisterRequest {
	return &RegisterRequest{
		Protocol: domain.WorkflowProtocolVersion, CodeVersion: "v1", URL: "https://shop.example.com/api/strait",
		Workflows: []domain.WorkflowDefinitionInput{{Slug: "order"}},
	}
}

func registerRefusal(t *testing.T, err error) *Error {
	t.Helper()
	refusal, ok := errors.AsType[*Error](err)
	require.True(t, ok, "want a refusal, got %v", err)
	return refusal
}

func TestWFL008_ARegistrationOfAnAddressTheGuardRefusesStoresNothing(t *testing.T) {
	t.Parallel()

	var asked []string
	service := unitService(t, func(_ context.Context, rawURL string) error {
		asked = append(asked, rawURL)
		return errors.New("private address")
	})
	req := validRequest()
	req.URL = "http://169.254.169.254/latest"
	_, err := service.Register(context.Background(), store.ProjectScope{}, req)
	refusal := registerRefusal(t, err)
	assert.Equal(t, CodeURLNotAllowed, refusal.Code)
	assert.Equal(t, 422, refusal.Status)
	assert.Equal(t, []string{req.URL}, asked)
	assert.NotContains(t, refusal.Message, "169.254", "a refusal never repeats the value")
}

func TestRegistrationRefusals(t *testing.T) {
	t.Parallel()

	tooMany := make([]domain.WorkflowDefinitionInput, domain.MaxWorkflowsPerRegistration+1)
	for i := range tooMany {
		tooMany[i].Slug = "w" + strings.Repeat("x", i)
	}
	for name, tc := range map[string]struct {
		edit  func(*RegisterRequest)
		code  string
		field string
	}{
		"an older protocol":           {edit: func(r *RegisterRequest) { r.Protocol = "0.9" }, code: CodeUpgradeRequired, field: "protocol"},
		"a code version with a space": {edit: func(r *RegisterRequest) { r.CodeVersion = "v 1" }, code: CodeBadRequest, field: "code_version"},
		"no workflow":                 {edit: func(r *RegisterRequest) { r.Workflows = nil }, code: CodeBadRequest, field: "workflows"},
		"101 workflows":               {edit: func(r *RegisterRequest) { r.Workflows = tooMany }, code: CodeBadRequest, field: "workflows"},
		"a slug listed twice": {
			edit: func(r *RegisterRequest) {
				r.Workflows = append(r.Workflows, domain.WorkflowDefinitionInput{Slug: "order"})
			},
			code: CodeBadRequest, field: "workflows[1].slug",
		},
		"a bad definition": {
			edit: func(r *RegisterRequest) { r.Workflows[0].Retry = json.RawMessage(`"fast"`) },
			code: CodeBadRequest, field: "workflows[0].retry",
		},
		"an address that is not http": {edit: func(r *RegisterRequest) { r.URL = "ftp://shop.example.com" }, code: CodeBadRequest, field: "url"},
		"a short secret":              {edit: func(r *RegisterRequest) { r.SigningSecret = "short" }, code: CodeBadRequest, field: "signing_secret"},
		"a long sdk name":             {edit: func(r *RegisterRequest) { r.SDKName = strings.Repeat("n", 65) }, code: CodeBadRequest, field: "sdk"},
		"WFL-247 an unknown version gone policy": {
			edit: func(r *RegisterRequest) { r.Workflows[0].VersionGone = "wait" },
			code: CodeBadRequest, field: "workflows[0].version_gone_policy",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			req := validRequest()
			tc.edit(req)
			_, err := unitService(t, allowAll).Register(context.Background(), store.ProjectScope{}, req)
			refusal := registerRefusal(t, err)
			assert.Equal(t, tc.code, refusal.Code)
			assert.Equal(t, tc.field, refusal.Field)
		})
	}
}

func TestNewSigningSecretIsLongEnoughAndFresh(t *testing.T) {
	t.Parallel()

	first, err := newSigningSecret()
	require.NoError(t, err)
	second, err := newSigningSecret()
	require.NoError(t, err)
	assert.GreaterOrEqual(t, first.Len(), domain.MinWorkflowSigningSecretBytes)
	assert.NotEqual(t, string(first.Reveal()), string(second.Reveal()))
}

func TestNewRequiresAStoreAndAGuard(t *testing.T) {
	t.Parallel()

	_, err := New(Config{CheckURL: allowAll})
	require.Error(t, err)
	_, err = New(Config{Store: store.New(nil)})
	require.Error(t, err, "a service without an SSRF guard would store any address")
}
