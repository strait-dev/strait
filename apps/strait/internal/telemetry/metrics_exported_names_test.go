package telemetry

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.yaml.in/yaml/v4"
)

var (
	instrumentConstructorRE = regexp.MustCompile(`^(Int64|Float64)(Observable)?(Counter|UpDownCounter|Gauge|Histogram)$`)
	queriedMetricRE         = regexp.MustCompile(`\bstrait_[a-z0-9_]+`)
)

const histogramFamily = "HISTOGRAM"

type declaredInstrument struct {
	constructor string
	name        string
	unit        string
	description string
	scope       string
	position    string
}

// exportedName is the family name operators expect for the declaration: the
// declared name, plus the _total every Prometheus counter carries.
func (d declaredInstrument) exportedName() string {
	counter := strings.HasSuffix(d.constructor, "Counter") && !strings.Contains(d.constructor, "UpDown")
	if counter && !strings.HasSuffix(d.name, "_total") {
		return d.name + "_total"
	}
	return d.name
}

// Not parallel: it replaces the default Prometheus registry and the global
// meter provider.
//
//nolint:paralleltest // see above; the subtests read the one scrape and stay in order
func TestExportedMetricNames(t *testing.T) {
	declared := declaredInstruments(t)
	require.Greater(t, len(declared), 200)
	exported := scrapeDeclaredInstruments(t, declared)

	t.Run("OBS-052 every instrument is scraped under its declared name", func(t *testing.T) {
		for _, instrument := range declared {
			assert.Contains(t, exported, instrument.exportedName(),
				"%s declares %s with unit %q", instrument.position, instrument.name, instrument.unit)
		}
	})

	t.Run("OBS-053 every name a rule or dashboard queries is scraped", func(t *testing.T) {
		queries := monitoringQueries(t)
		require.Greater(t, len(queries), 100)
		for _, query := range queries {
			for _, name := range queriedMetricRE.FindAllString(query.expr, -1) {
				assert.True(t, scraped(exported, name), "%s queries %s, which no instrument exports", query.source, name)
			}
		}
	})

	// The families that have a record or observe call are the keys of the label map.
	emitted := emittedMetricLabels(t, declared)

	t.Run("OBS-096 every declared instrument is recorded", func(t *testing.T) {
		for _, instrument := range declared {
			assert.Contains(t, emitted, instrument.exportedName(),
				"%s declares %s, which nothing records", instrument.position, instrument.name)
		}
	})

	t.Run("OBS-024 the metric reference lists every metric and its type", func(t *testing.T) {
		checkMetricReference(t, declared)
	})

	t.Run("OBS-057 every label a rule or dashboard uses is on the metric", func(t *testing.T) {
		for _, use := range monitoringLabelUses(t) {
			assert.True(t, hasLabel(emitted, use.metric, use.label),
				"%s uses label %q of %s, which carries %v", use.source, use.label, use.metric,
				slices.Sorted(maps.Keys(emitted[familyOf(emitted, use.metric)])))
		}
	})
}

// scraped reports whether name is a series of an exported family. A histogram
// family is queried only through its _bucket, _count and _sum series.
func scraped(exported map[string]string, name string) bool {
	if kind, ok := exported[name]; ok {
		return kind != histogramFamily
	}
	for _, suffix := range []string{"_bucket", "_count", "_sum"} {
		if base, ok := strings.CutSuffix(name, suffix); ok {
			return exported[base] == histogramFamily
		}
	}
	return false
}

// scrapeDeclaredInstruments creates each declared instrument on the provider
// InitMetrics installs, records one value, and returns the type of each family a
// scrape holds.
func scrapeDeclaredInstruments(t *testing.T, declared []declaredInstrument) map[string]string {
	t.Helper()

	registry := prom.NewRegistry()
	previousRegisterer, previousGatherer := prom.DefaultRegisterer, prom.DefaultGatherer
	prom.DefaultRegisterer, prom.DefaultGatherer = registry, registry
	previousProvider := otel.GetMeterProvider()
	t.Cleanup(func() {
		prom.DefaultRegisterer, prom.DefaultGatherer = previousRegisterer, previousGatherer
		otel.SetMeterProvider(previousProvider)
	})

	_, _, shutdown, err := InitMetrics("strait", "test")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, shutdown(context.Background())) })

	for _, instrument := range declared {
		recordOnce(t, otel.Meter(instrument.scope), instrument)
	}

	families, err := registry.Gather()
	require.NoError(t, err)

	exported := make(map[string]string, len(families))
	for _, family := range families {
		exported[family.GetName()] = family.GetType().String()
	}
	return exported
}

func recordOnce(t *testing.T, meter metric.Meter, d declaredInstrument) {
	t.Helper()
	ctx := context.Background()
	unit, description := metric.WithUnit(d.unit), metric.WithDescription(d.description)
	observeInt := metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
		o.Observe(1)
		return nil
	})
	observeFloat := metric.WithFloat64Callback(func(_ context.Context, o metric.Float64Observer) error {
		o.Observe(1)
		return nil
	})

	var err error
	switch d.constructor {
	case "Int64Counter":
		var i metric.Int64Counter
		if i, err = meter.Int64Counter(d.name, unit, description); err == nil {
			i.Add(ctx, 1)
		}
	case "Float64Counter":
		var i metric.Float64Counter
		if i, err = meter.Float64Counter(d.name, unit, description); err == nil {
			i.Add(ctx, 1)
		}
	case "Int64UpDownCounter":
		var i metric.Int64UpDownCounter
		if i, err = meter.Int64UpDownCounter(d.name, unit, description); err == nil {
			i.Add(ctx, 1)
		}
	case "Int64Gauge":
		var i metric.Int64Gauge
		if i, err = meter.Int64Gauge(d.name, unit, description); err == nil {
			i.Record(ctx, 1)
		}
	case "Float64Gauge":
		var i metric.Float64Gauge
		if i, err = meter.Float64Gauge(d.name, unit, description); err == nil {
			i.Record(ctx, 1)
		}
	case "Int64Histogram":
		var i metric.Int64Histogram
		if i, err = meter.Int64Histogram(d.name, unit, description); err == nil {
			i.Record(ctx, 1)
		}
	case "Float64Histogram":
		var i metric.Float64Histogram
		if i, err = meter.Float64Histogram(d.name, unit, description); err == nil {
			i.Record(ctx, 1)
		}
	case "Int64ObservableGauge":
		_, err = meter.Int64ObservableGauge(d.name, unit, description, observeInt)
	case "Float64ObservableGauge":
		_, err = meter.Float64ObservableGauge(d.name, unit, description, observeFloat)
	case "Int64ObservableCounter":
		_, err = meter.Int64ObservableCounter(d.name, unit, description, observeInt)
	case "Float64ObservableCounter":
		_, err = meter.Float64ObservableCounter(d.name, unit, description, observeFloat)
	default:
		require.Failf(t, "unhandled instrument constructor", "%s at %s", d.constructor, d.position)
	}
	require.NoError(t, err, d.position)
}

// declaredInstruments reads every instrument the server code declares. A name,
// unit or description that is not a string literal fails the test, so no
// instrument can drop out of the check.
func declaredInstruments(t *testing.T) []declaredInstrument {
	t.Helper()
	root := moduleRoot(t)
	files := token.NewFileSet()
	var declared []declaredInstrument

	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			// The guard wraps instruments that callers declare.
			if entry.Name() == "metricguard.go" {
				return nil
			}
			file, err := parser.ParseFile(files, path, nil, 0)
			if err != nil {
				return err
			}
			scope, err := filepath.Rel(root, filepath.Dir(path))
			if err != nil {
				return err
			}
			ast.Inspect(file, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				selector, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || !instrumentConstructorRE.MatchString(selector.Sel.Name) || len(call.Args) == 0 {
					return true
				}
				position := files.Position(call.Pos()).String()
				instrument := declaredInstrument{
					constructor: selector.Sel.Name,
					name:        literalString(t, call.Args[0], position),
					scope:       scope,
					position:    position,
				}
				for _, option := range call.Args[1:] {
					applyOption(t, &instrument, option, position)
				}
				declared = append(declared, instrument)
				return true
			})
			return nil
		})
		require.NoError(t, err)
	}
	return declared
}

func applyOption(t *testing.T, instrument *declaredInstrument, option ast.Expr, position string) {
	t.Helper()
	call, ok := option.(*ast.CallExpr)
	if !ok {
		return
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return
	}
	switch selector.Sel.Name {
	case "WithUnit":
		instrument.unit = literalString(t, call.Args[0], position)
	case "WithDescription":
		instrument.description = literalString(t, call.Args[0], position)
	}
}

func literalString(t *testing.T, expr ast.Expr, position string) string {
	t.Helper()
	switch value := expr.(type) {
	case *ast.BasicLit:
		unquoted, err := strconv.Unquote(value.Value)
		require.NoError(t, err, position)
		return unquoted
	case *ast.BinaryExpr:
		return literalString(t, value.X, position) + literalString(t, value.Y, position)
	default:
		require.Failf(t, "metric name, unit and description must be string literals", "%s", position)
		return ""
	}
}

type monitoringQuery struct {
	source string
	expr   string
}

// monitoringQueries returns every PromQL expression of the rule files and the
// Grafana dashboards.
func monitoringQueries(t *testing.T) []monitoringQuery {
	t.Helper()
	monitoring := filepath.Join(moduleRoot(t), "monitoring")
	var queries []monitoringQuery

	for _, path := range []string{
		filepath.Join(monitoring, "prometheus-rules.yaml"),
		filepath.Join(monitoring, "grafana", "audit-alerts.yaml"),
	} {
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		var doc prometheusRuleDoc
		require.NoError(t, yaml.Unmarshal(raw, &doc))
		for _, group := range doc.Groups {
			for _, rule := range group.Rules {
				queries = append(queries, monitoringQuery{source: filepath.Base(path) + " " + rule.Alert + rule.Record, expr: rule.Expr})
			}
		}
	}

	dashboards, err := filepath.Glob(filepath.Join(monitoring, "grafana", "*.json"))
	require.NoError(t, err)
	for _, path := range dashboards {
		for _, expr := range dashboardExpressions(t, path) {
			queries = append(queries, monitoringQuery{source: filepath.Base(path), expr: expr})
		}
	}
	return queries
}
