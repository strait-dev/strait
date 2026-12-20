//go:build integration

package rest

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
)

// textInAnswers is where an answer may hold a UUID, by the end of the path to it: names that are not Strait's (a worker's too), which the
// fixture makes UUIDs, and the details of an entry of the Record, which its signature covers as they are stored.
var textInAnswers = regexp.MustCompile(`(^|\.)(organization_id|event_key|worker_id)$|\.details\.`)

// TestREST029_NoAnswerHoldsABareUUID calls every operation with the ids of the caller's own rows, the reads first, and
// looks for a UUID in what it answers.
func TestREST029_NoAnswerHoldsABareUUID(t *testing.T) {
	s := newTenancySweep(t)
	turn := map[string]int{http.MethodGet: 0, http.MethodDelete: 2}
	turnOf := func(method string) int {
		if at, ok := turn[method]; ok {
			return at
		}
		return 1
	}
	ops := slices.Clone(s.api.srv.operations().ops)
	slices.SortStableFunc(ops, func(a, b *operation) int { return turnOf(a.method) - turnOf(b.method) })

	read := 0
	for _, op := range ops {
		if op.plane == PlaneStream || op.id == "export-audit-events" {
			// The signature of an exported entry covers its stored ids.
			continue
		}
		kinds := []string{"run"}
		if strings.Contains(op.path, "{run_id}") && op.method == http.MethodGet && !onSDK(op) {
			kinds = append(kinds, "pipelineRun", "workflowRun")
		}
		for _, kind := range kinds {
			answer := s.callOwn(op, kind)
			body := answer.Body.String()
			if op.method == http.MethodGet && answer.Code == http.StatusOK {
				read++
			} else {
				t.Logf("%s (%s): %d %.200s", op.name(), kind, answer.Code, body)
			}
			assert.NotContains(t, body, store.MalformedIDMessage, op.name())
			for _, field := range publicidtest.Bare(answer.Body.Bytes()) {
				if !textInAnswers.MatchString(field) && !strings.HasPrefix(op.path, "/v2/workers") {
					t.Errorf("%s (%s): %s holds a UUID", op.name(), kind, field)
				}
			}
			assert.Empty(t, publicidtest.BareHeaders(answer.Header()), op.name())
		}
	}
	assert.Greater(t, read, 100, "reads that gave an answer")
}

// callOwn calls op with the public ids of the caller's own rows. kind is the run that a path with a run names.
func (s *tenancySweep) callOwn(op *operation, kind string) *httptest.ResponseRecorder {
	path := tenancyParam.ReplaceAllStringFunc(op.path, func(token string) string {
		param := strings.Trim(token, "{}")
		id := s.tenancyRoute(op.path, param, s.own, s.mine, s.myOrg)
		if param == pathParamRunID {
			id = s.own[kind]
		}
		if known, ok := pathIDs[param]; ok {
			return publicid.Encode(known.prefix, id)
		}
		return id
	})
	var pairs []string
	for name, id := range s.ids {
		if id != "" {
			pairs = append(pairs, id, s.own[name])
		}
	}
	own := strings.NewReplacer(pairs...)
	caller := "key"
	switch {
	case onSDK(op):
		caller = "run token"
	case op.plane == PlaneInstance, op.plane == PlaneOrganization:
		caller = "internal"
	}
	return s.request(caller, op.method, path+own.Replace(s.query(op.path)), own.Replace(s.body(op.method, op.path)))
}

func onSDK(op *operation) bool { return strings.HasPrefix(op.path, "/v2/sdk/") }
