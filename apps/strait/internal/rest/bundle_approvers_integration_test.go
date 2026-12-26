//go:build integration

package rest

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
)

// PIPE-115: an approval that names an API key works when the pipeline comes from a bundle. The decision compares the
// stored entry with the UUID of the key, so the public id of the file is not what the step keeps.
func TestApplyBundleApprovers_PIPE115(t *testing.T) {
	const keyID = "0198f1a2-0000-7000-8000-0000000000aa"
	shown := publicid.Approver("apikey:" + keyID)
	require.True(t, strings.HasPrefix(shown, "apikey:key_"), shown)
	document := fmt.Sprintf(`{"version":"2","resources":{
		"jobs":[{"slug":"charge","name":"Charge","endpoint_url":"https://example.com/charge"}],
		"pipelines":[{"slug":"order","name":"Order","steps":[
			{"step_ref":"charge","job_slug":"charge"},
			{"step_ref":"approve","step_type":"approval","depends_on":["charge"],"approval_timeout_secs":600,"approval_approvers":[%q,"ana"]}]}]}}`, shown)
	a := newBundleAPI(t)
	a.apply(t, document)

	stored := lo.FlatMap(slices.Concat(lo.Values(a.config(t).Steps)...), func(step domain.PipelineStep, _ int) []string { return step.ApprovalApprovers })
	assert.ElementsMatch(t, []string{"apikey:" + keyID, "ana"}, stored)
	assert.Contains(t, a.export(t), shown, "an export shows the public id")
	assert.Empty(t, a.apply(t, document).Applied, "a second apply changes nothing")
}
