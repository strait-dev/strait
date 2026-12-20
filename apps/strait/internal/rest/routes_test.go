package rest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// approvedRoute is a line of testdata/routes.txt, the route table of the public API: method, path, operation id,
// plane, status, and the permission as the rest of the line.
type approvedRoute struct {
	method, path, id, plane, permission string
	status                              int
}

func approvedRoutes(t *testing.T) map[string]approvedRoute {
	t.Helper()
	file, err := os.ReadFile("testdata/routes.txt")
	require.NoError(t, err)
	routes := map[string]approvedRoute{}
	for line := range strings.Lines(string(file)) {
		field := strings.SplitN(strings.TrimSpace(line), " ", 6)
		require.Len(t, field, 6, line)
		status, err := strconv.Atoi(field[4])
		require.NoError(t, err, line)
		require.NotContains(t, routes, field[2])
		routes[field[2]] = approvedRoute{method: field[0], path: field[1], id: field[2], plane: field[3], status: status, permission: field[5]}
	}
	return routes
}

// publicPlane is the name that the route table gives the door of an operation.
func publicPlane(plane Plane) string {
	switch plane {
	case PlanePublic, PlaneDeviceLogin:
		return "public"
	case PlaneStream:
		return "stream"
	case PlaneDownload, PlaneSupportBundle:
		return "download"
	case PlaneInstance:
		return "instance"
	case PlaneRun, PlaneWorkflowCall:
		return "run"
	default:
		return "customer"
	}
}

// Every operation is in the approved route table, with its method, path, door and status, and every line
// of the table is served: a route that is added goes into the table with its code.
func TestRoutes_AreTheApprovedTable(t *testing.T) {
	t.Parallel()
	approved := approvedRoutes(t)
	live := map[string]bool{}
	for _, op := range mountedTable(t).ops {
		live[op.id] = true
		want, ok := approved[op.id]
		if !assert.True(t, ok, "%s is not in the route table", op.name()) {
			continue
		}
		got := approvedRoute{method: op.method, path: op.path, id: op.id, plane: publicPlane(op.plane), status: op.status, permission: want.permission}
		assert.Equal(t, want, got)
	}
	for id := range approved {
		assert.True(t, live[id], "%s is in the route table and is not served", id)
	}
}

// Every operation names its types, and every status that it answers with, so the document and the caller know them.
// The server does not start without them (TestREST575_IncompleteOperationStopsTheServer).
func TestREST005_OperationsDeclareTheirTypes(t *testing.T) {
	t.Parallel()
	paths := openAPIPathsOf(t, newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil))
	for _, op := range mountedTable(t).ops {
		doc := mustBe[map[string]any](t, paths[op.path][strings.ToLower(op.method)])
		responses := mustBe[map[string]any](t, doc["responses"])
		for _, code := range lo.Without(op.errors, CodeAny) {
			assert.Contains(t, responses, strconv.Itoa(code.status()), "%s: %s", op.name(), code)
		}
		if op.plane != PlaneStream && op.status != http.StatusNoContent && op.status < http.StatusMultipleChoices {
			assert.Contains(t, responses[strconv.Itoa(op.status)], "content", "%s names no answer", op.name())
		}
		declared := lo.FilterMap(anySlice(doc["parameters"]), func(p any, _ int) (string, bool) {
			param, _ := p.(map[string]any)
			name, _ := param["name"].(string)
			return name, param["in"] == "path"
		})
		assert.ElementsMatch(t, pathParamNames(op.path), declared, "%s: the input names every part of the path", op.name())
	}
}

func anySlice(v any) []any {
	list, _ := v.([]any)
	return list
}

var pathParamPattern = regexp.MustCompile(`\{([^}]+)\}`)

func pathParamNames(path string) []string {
	return lo.Map(pathParamPattern.FindAllStringSubmatch(path, -1), func(m []string, _ int) string { return m[1] })
}

// Who calls, in which project and environment, comes from the context that the middleware sets. Only these files may
// read it from a header.
func TestREST006_OnlyTheMiddlewareReadsWhoCalls(t *testing.T) {
	t.Parallel()
	doors := []string{"auth_prefetch.go", "middleware.go", "sdk.go", "sdk_workflow_steps.go", "server.go", "sessions.go", "support_grants.go"}
	identity := regexp.MustCompile(`(?i)^"(authorization|x-internal-secret|x-project-id|x-actor-.*|x-environment.*|x-org.*)"$`)
	inputTag := regexp.MustCompile(`(?i)header:"(authorization|x-internal-secret|x-project-id|x-actor-.*|x-environment.*|x-org.*)"`)
	files, err := parser.ParseDir(token.NewFileSet(), ".", func(f os.FileInfo) bool { return !strings.HasSuffix(f.Name(), "_test.go") }, 0) //nolint:staticcheck // Build tags do not matter here.
	require.NoError(t, err)
	seen := map[string]bool{}
	for name, file := range files["rest"].Files {
		ast.Inspect(file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.Field:
				if n.Tag != nil {
					assert.NotRegexp(t, inputTag, n.Tag.Value, "%s: an input reads the header itself", name)
				}
			case *ast.CallExpr:
				if fun, ok := n.Fun.(*ast.SelectorExpr); ok && fun.Sel.Name == "Get" && len(n.Args) == 1 {
					if arg, ok := n.Args[0].(*ast.BasicLit); ok && identity.MatchString(arg.Value) {
						seen[name] = true
					}
				}
			}
			return true
		})
	}
	assert.ElementsMatch(t, doors, slices.Collect(maps.Keys(seen)))
}
