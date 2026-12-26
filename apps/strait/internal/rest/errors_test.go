package rest

import (
	"cmp"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

// domainErrorNames is the sentinel errors and the error types that the domain package exports, and the types among
// them that say their kind.
func domainErrorNames(t *testing.T) (sentinels, types, tagged []string) {
	t.Helper()
	files, err := filepath.Glob("../domain/*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					value, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for _, ident := range value.Names {
						if rest, ok := strings.CutPrefix(ident.Name, "Err"); ok && ast.IsExported(rest) {
							sentinels = append(sentinels, ident.Name)
						}
					}
				}
			case *ast.FuncDecl:
				if decl.Recv == nil || decl.Name.Name != "Error" && decl.Name.Name != "ErrorKind" {
					continue
				}
				star, ok := decl.Recv.List[0].Type.(*ast.StarExpr)
				if !ok {
					continue
				}
				receiver := star.X.(*ast.Ident).Name
				if decl.Name.Name == "Error" {
					types = append(types, receiver)
				} else {
					tagged = append(tagged, receiver)
				}
			}
		}
	}
	return sentinels, types, tagged
}

// Every error the domain exports has one status and one code. A new one fails here until errors.go says which.
func TestDOM095_EveryDomainErrorIsInTheTable(t *testing.T) {
	t.Parallel()
	source, err := os.ReadFile("errors.go")
	require.NoError(t, err)
	sentinels, types, tagged := domainErrorNames(t)
	require.Contains(t, sentinels, "ErrJobDisabled")
	require.Contains(t, tagged, "InvalidIDError")

	for _, name := range sentinels {
		assert.Contains(t, string(source), "{err: domain."+name+",", "domain.%s has no row in errorKinds", name)
	}
	for _, name := range types {
		inTable := slices.Contains(tagged, name) || strings.Contains(string(source), "[*domain."+name+"]")
		assert.True(t, inTable, "domain.%s says no kind and has no row in errors.go", name)
	}
}

func TestDOM095_EachKindHasOneAnswer(t *testing.T) {
	t.Parallel()
	seen := map[error]bool{}
	for _, kind := range errorKinds {
		assert.False(t, seen[kind.err], "%v has two rows", kind.err)
		seen[kind.err] = true
		answer, ok := kindAnswer(kind.err)
		require.True(t, ok)
		want := kind.code
		if want == "" {
			want = statusCodes[kind.status]
		}
		require.Contains(t, reflect.TypeFor[APIError]().Field(0).Tag.Get("enum"), want, "the API documents the code")
		assert.Equal(t, kind.code, answer.body.Code, "%v", kind.err)
		assert.Equal(t, cmp.Or(kind.message, kind.err.Error()), answer.body.Message, "%v is answered by its own row", kind.err)

		const around = "select from a_table"
		w := httptest.NewRecorder()
		writeTypedError(w, nil, internalError("failed to do it", fmt.Errorf("%s: %w", around, kind.err)))

		assert.Equal(t, kind.status, w.Code, "%v", kind.err)
		got := decodeAPIError(t, w)
		assert.Equal(t, want, got.Code, "%v", kind.err)
		if !kind.explains {
			assert.NotContains(t, got.Message, around, "%v: what wrapped the error is not for the caller", kind.err)
		}
	}
}

func TestDOM095_TypedDomainErrors(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		err    error
		status int
		code   string
	}{
		{&domain.InvalidIDError{Reason: domain.IDBadCharacter}, http.StatusBadRequest, ErrorCodeBadRequest},
		{&domain.InvalidTransitionError{Subject: "run", From: "completed", To: "queued"}, http.StatusConflict, ErrorCodeInvalidRunStatus},
		{&domain.HeldActionRunStateError{RunState: domain.RunStateCompleted}, http.StatusConflict, ErrorCodeConflict},
		{&domain.InvalidTagError{Problem: domain.TagEmptyKey}, http.StatusBadRequest, ErrorCodeBadRequest},
		{&domain.PayloadTooLargeError{Size: 2, Limit: 1}, http.StatusRequestEntityTooLarge, ErrorCodePayloadTooLarge},
		{&domain.InvalidAmountError{Problem: domain.AmountNegative}, http.StatusBadRequest, ErrorCodeBadRequest},
		{&domain.InvalidMetadataError{Problem: domain.MetadataTooDeep}, http.StatusBadRequest, ErrorCodeBadRequest},
		{domain.NewRunNotFoundErrorForID(uuid.New()), http.StatusNotFound, ErrorCodeNotFound},
		{&domain.TriggerWindowError{}, http.StatusBadRequest, ErrorCodeBadRequest},
		{&domain.WorkflowFieldError{Field: "slug", Reason: "bad"}, http.StatusBadRequest, ErrorCodeBadRequest},
		{&domain.StepGraphError{Message: "a loop"}, http.StatusBadRequest, ErrorCodeBadRequest},
		// No request causes these: the server, its settings or its rows are wrong.
		{&domain.UnknownValueError{Subject: "status"}, http.StatusInternalServerError, ErrorCodeInternalError},
		{&domain.InvalidFailureReasonError{}, http.StatusInternalServerError, ErrorCodeInternalError},
		{&domain.RunDefinitionError{}, http.StatusInternalServerError, ErrorCodeInternalError},
		{&domain.UndecodableError{}, http.StatusInternalServerError, ErrorCodeInternalError},
		{&domain.ConfigError{Field: "X"}, http.StatusInternalServerError, ErrorCodeInternalError},
		{&domain.FieldError{Field: "x"}, http.StatusInternalServerError, ErrorCodeInternalError},
		{&domain.EndpointError{StatusCode: 502}, http.StatusInternalServerError, ErrorCodeInternalError},
		{&domain.DeclaredError{}, http.StatusInternalServerError, ErrorCodeInternalError},
	} {
		w := httptest.NewRecorder()
		writeTypedError(w, nil, internalError("failed to do it", fmt.Errorf("wrapped: %w", tt.err)))

		assert.Equal(t, tt.status, w.Code, "%T", tt.err)
		assert.Equal(t, tt.code, decodeAPIError(t, w).Code, "%T", tt.err)
	}
}

// An error made of two kinds is answered as the one that says more.
func TestDOM095_TheFirstKindAnswers(t *testing.T) {
	t.Parallel()
	both := fmt.Errorf("%w: %w", runs.ErrReplayTargetDisabled, domain.ErrPipelineDisabled)
	assert.Equal(t, replayTargetGone, answerOf(both).body.Message)
	assert.Equal(t, http.StatusNotFound, answerOf(fmt.Errorf("run: %w", store.ErrRunNotFound)).status)
	assert.Equal(t, access.AdminOnlyReason, answerOf(access.ErrAdminOnly).body.Message)
	assert.Equal(t, http.StatusInternalServerError, answerOf(errors.New("anything else")).status)
}
