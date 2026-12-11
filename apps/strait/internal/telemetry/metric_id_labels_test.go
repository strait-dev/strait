package telemetry

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestMetricIDLabels(t *testing.T) {
	t.Parallel()

	t.Run("OBS-056 the meter provider strips job and project labels", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithView(tenantLabelDenyView()))
		counter, err := provider.Meter("test").Int64Counter("strait_test_total")
		require.NoError(t, err)

		counter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("job_id", "job-1"),
			attribute.String("project", "proj-1"),
			attribute.String("project_id", "proj-1"),
			attribute.String("run_id", "run-1"),
			attribute.String("status", "ok"),
		))

		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &collected))
		require.Len(t, collected.ScopeMetrics, 1)
		sum, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
		require.True(t, ok)
		require.Len(t, sum.DataPoints, 1)
		assert.Equal(t, []attribute.KeyValue{attribute.String("status", "ok")}, sum.DataPoints[0].Attributes.ToSlice())
	})

	t.Run("OBS-060 the meter provider strips workflow, step and host labels", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithView(tenantLabelDenyView()))
		counter, err := provider.Meter("test").Int64Counter("strait_test_total")
		require.NoError(t, err)

		counter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("workflow_id", "wf-1"),
			attribute.String("step_ref", "charge"),
			attribute.String("url_host", "hooks.example.com"),
			attribute.String("state", "open"),
		))

		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &collected))
		require.Len(t, collected.ScopeMetrics, 1)
		sum, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
		require.True(t, ok)
		require.Len(t, sum.DataPoints, 1)
		assert.Equal(t, []attribute.KeyValue{attribute.String("state", "open")}, sum.DataPoints[0].Attributes.ToSlice())
	})

	t.Run("OBS-056 OBS-060 no call site passes an unbounded name to a metric", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, metricCallsWithDeniedKeys(t))
	})
}

// metricCallsWithDeniedKeys returns the positions of metric.WithAttributes
// calls that spell out a denied key.
func metricCallsWithDeniedKeys(t *testing.T) []string {
	t.Helper()
	root := moduleRoot(t)
	files := token.NewFileSet()
	var found []string

	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			file, err := parser.ParseFile(files, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				selector, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || selector.Sel.Name != "WithAttributes" {
					return true
				}
				// trace.WithAttributes puts ids on spans, where they belong.
				if pkg, ok := selector.X.(*ast.Ident); !ok || (pkg.Name != "metric" && pkg.Name != "otelmetric") {
					return true
				}
				for _, arg := range call.Args {
					key := literalAttributeKey(arg)
					if slices.Contains(metricDeniedAttributeKeys, attribute.Key(key)) {
						found = append(found, files.Position(arg.Pos()).String()+" "+key)
					}
				}
				return true
			})
			return nil
		})
		require.NoError(t, err)
	}
	return found
}

// literalAttributeKey returns the key of an attribute.String("key", ...) call.
func literalAttributeKey(expr ast.Expr) string {
	call, ok := expr.(*ast.CallExpr)
	if !ok || len(call.Args) == 0 {
		return ""
	}
	literal, ok := call.Args[0].(*ast.BasicLit)
	if !ok {
		return ""
	}
	key, err := strconv.Unquote(literal.Value)
	if err != nil {
		return ""
	}
	return key
}
