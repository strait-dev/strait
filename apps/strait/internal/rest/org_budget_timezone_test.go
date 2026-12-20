package rest

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A time zone that was not saved leaves no record that it was.
func TestOrgBudgetTimezoneFailureIsNotAudited_USE128(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{ResolveOrgScopeFunc: orgScopeStub}
	budgets := &mockBudgetService{err: errors.New("database unavailable")}
	srv := newBudgetTestServer(t, ms, budgets)

	_, err := srv.handlePutOrgCostTimezone(budgetCaller("proj-A", "org-A"),
		&PutOrgCostTimezoneInput{OrgID: "org-A", Body: orgCostTimezone{Timezone: "Asia/Tokyo"}})
	srv.Close()

	require.Error(t, err)
	assert.Empty(t, ms.AppendAuditEventsCalls())
}
