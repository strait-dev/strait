// Package depguardcheck is the source of the import rules between the server's
// packages. It generates the depguard section of .golangci.yml, holds the
// allow-list of imports that break the rules today, and checks the source tree
// against both.
package depguardcheck

import (
	"slices"
	"strings"
)

// modulePath is the Go module path every internal import starts with.
const modulePath = "strait"

// pgxPrefix matches every package of the database driver.
const pgxPrefix = "github.com/jackc/pgx"

// Kind says why a unit has the imports it has.
type Kind string

const (
	// KindModule is a module of the allowed edges table.
	KindModule Kind = "module"
	// KindShared is a package that modules may import freely.
	KindShared Kind = "shared"
	// KindCurrent is a package that holds code no module owns yet. It may import
	// the shared packages; every other import is on the allow-list.
	KindCurrent Kind = "current"
	// KindTool is a check, a linter or a protocol client that is not part of the server.
	KindTool Kind = "tool"
)

// Unit is one set of files that follows one import rule.
type Unit struct {
	// Name is the depguard rule name, printed with every finding.
	Name string
	// Dir is the directory the rule covers, relative to the Go module root.
	Dir  string
	Kind Kind
	// Except lists directories under Dir that have their own unit.
	Except []string
	// Imports lists the internal packages the unit may import beyond the shared
	// ones of its kind, relative to the module root.
	Imports []string
	// Driver is true when the unit may import the database driver.
	Driver bool
	// Pure forbids the shared packages, the network, the process, and the
	// database, leaving domain and errors.
	Pure bool
}

// TableRow is one row of the allowed edges table in
// docs/architecture/overview.md.
type TableRow struct {
	Module string
	// MayImport lists module names, not directories.
	MayImport []string
}

// allModules marks a row that may import any module interface.
const allModules = "*"

// Table returns the allowed edges between modules.
func Table() []TableRow {
	return []TableRow{
		{Module: "runs", MayImport: []string{"dispatch", "usage", "events", "record", "projects"}},
		{Module: "dispatch", MayImport: []string{"workers", "projects"}},
		{Module: "triggers", MayImport: []string{"runs"}},
		{Module: "pipelines", MayImport: []string{"runs", "dispatch", "approvals"}},
		{Module: "workflows", MayImport: []string{"runs", "dispatch"}},
		{Module: "actions", MayImport: []string{"runs", "rules", "approvals", "dispatch", "record", "usage"}},
		{Module: "rules"},
		{Module: "approvals", MayImport: []string{"events", "record", "access"}},
		{Module: "record", MayImport: []string{"projects"}},
		{Module: "agents", MayImport: []string{"runs", "actions"}},
		{Module: "entities", MayImport: []string{"runs", "dispatch", "events"}},
		{Module: "principals"},
		{Module: "access"},
		{Module: "projects"},
		{Module: "usage"},
		{Module: "insights"},
		{Module: "events"},
		{Module: "workers", MayImport: []string{"access"}},
		{Module: "bigvalue"},
		{Module: "bundles"},
		{Module: "debug"},
		{Module: "rest", MayImport: []string{allModules}},
		{Module: "mcp", MayImport: []string{allModules}},
	}
}

// protoDir holds the generated worker protocol types.
const protoDir = "internal/workers/proto"

// sharedDirs are open to every module and every current package.
var sharedDirs = []string{
	"internal/config",
	"internal/crashpoint",
	"internal/crypto",
	"internal/deadletter",
	"internal/dispatch/workertask",
	"internal/domain",
	"internal/errors",
	"internal/groupcommit",
	"internal/pgtuning",
	"internal/publicid",
	"internal/redisadapter",
	"internal/store",
	"internal/telemetry",
	"internal/testutil",
	"internal/wake",
}

// leafImports are the leaf helpers only some modules may import. httputil is the
// SSRF-guarded client: only dispatch and the event sinks call customer URLs.
var leafImports = map[string][]string{
	"internal/httputil":  {"dispatch", "events", "clickhouse", "logdrain", "notification", "webhook"},
	"internal/cache":     {"runs", "rest", "access"},
	"internal/ratelimit": {"runs", "rest", "access"},
}

// sinkDirs are the packages that deliver events today.
var sinkDirs = []string{
	"internal/clickhouse",
	"internal/logdrain",
	"internal/notification",
	"internal/pubsub",
	"internal/webhook",
}

// Units returns every rule unit, sorted by name.
func Units() []Unit {
	units := slices.Concat(moduleUnits(), sharedUnits(), currentUnits(), toolUnits(), clientUnits())
	for i := range units {
		for leaf, users := range leafImports {
			if slices.Contains(users, units[i].Name) {
				units[i].Imports = append(units[i].Imports, leaf)
			}
		}
		slices.Sort(units[i].Imports)
		units[i].Imports = slices.Compact(units[i].Imports)
	}
	slices.SortFunc(units, func(a, b Unit) int { return strings.Compare(a.Name, b.Name) })
	return units
}

func moduleUnits() []Unit {
	table := Table()
	var units []Unit
	for _, row := range table {
		u := Unit{Name: row.Module, Dir: "internal/" + row.Module, Kind: KindModule}
		for _, to := range row.MayImport {
			if to == allModules {
				for _, other := range table {
					u.Imports = append(u.Imports, "internal/"+other.Module)
				}
				continue
			}
			u.Imports = append(u.Imports, "internal/"+to)
		}
		units = append(units, u)
	}
	for i := range units {
		switch units[i].Name {
		case "events":
			units[i].Imports = append(units[i].Imports, sinkDirs...)
		case "rest":
			// The portable form of a project and the schema of the SDK config, which rest serves.
			units[i].Imports = append(units[i].Imports, "internal/bundle", "schemas")
		case "rules":
			units[i].Pure = true
			units[i].Except = []string{"internal/rules/loader"}
		case "workers":
			units[i].Except = []string{protoDir}
		}
	}
	// The rules loader is the adapter that reads tables, so the rules package
	// itself stays pure.
	return append(units, Unit{
		Name:    "rules-loader",
		Dir:     "internal/rules/loader",
		Kind:    KindModule,
		Imports: []string{"internal/principals", "internal/rules"},
	})
}

func sharedUnits() []Unit {
	return []Unit{
		{Name: "cache", Dir: "internal/cache", Kind: KindShared, Imports: []string{"internal/domain", "internal/errors", "internal/redisadapter", "internal/store", "internal/telemetry"}},
		{Name: "config", Dir: "internal/config", Kind: KindShared, Imports: []string{"internal/crypto", "internal/deadletter", "internal/domain", "internal/errors"}},
		{Name: "crashpoint", Dir: "internal/crashpoint", Kind: KindShared},
		{Name: "crypto", Dir: "internal/crypto", Kind: KindShared, Imports: []string{"internal/domain", "internal/errors"}},
		{Name: "deadletter", Dir: "internal/deadletter", Kind: KindShared, Imports: []string{"internal/domain"}},
		{Name: "domain", Dir: "internal/domain", Kind: KindShared},
		{Name: "errors", Dir: "internal/errors", Kind: KindShared, Imports: []string{"internal/domain"}},
		{Name: "groupcommit", Dir: "internal/groupcommit", Kind: KindShared},
		{Name: "httputil", Dir: "internal/httputil", Kind: KindShared, Imports: []string{"internal/domain", "internal/errors"}},
		{Name: "ratelimit", Dir: "internal/ratelimit", Kind: KindShared, Imports: []string{"internal/domain", "internal/errors", "internal/redisadapter", "internal/telemetry"}},
		{Name: "pgtuning", Dir: "internal/pgtuning", Kind: KindShared},
		{Name: "publicid", Dir: "internal/publicid", Kind: KindShared, Imports: []string{"internal/domain"}},
		{Name: "redisadapter", Dir: "internal/redisadapter", Kind: KindShared},
		{
			Name: "store", Dir: "internal/store", Kind: KindShared, Driver: true,
			Imports: []string{"internal/config", "internal/crashpoint", "internal/crypto", "internal/domain", "internal/errors", "internal/telemetry", "internal/wake", "migrations"},
		},
		{
			Name: "telemetry", Dir: "internal/telemetry", Kind: KindShared,
			Imports: []string{"internal/config", "internal/crypto", "internal/domain", "internal/errors", "internal/store"},
		},
		// testutil starts real databases for tests and is not in the binary.
		{Name: "testutil", Dir: "internal/testutil", Kind: KindShared, Driver: true, Imports: append(slices.Clone(sharedDirs), "migrations")},
		// wake is the pool hook that sends a node's wakes after its commits.
		{Name: "wake", Dir: "internal/wake", Kind: KindShared, Driver: true},
	}
}

func currentUnits() []Unit {
	current := func(name, dir string, imports ...string) Unit {
		return Unit{Name: name, Dir: dir, Kind: KindCurrent, Imports: imports}
	}
	return []Unit{
		current("apikeycache", "internal/apikeycache"),
		current("bundle", "internal/bundle"),
		current("clickhouse", "internal/clickhouse"),
		current("dbscan", "internal/dbscan"),
		current("eventfilter", "internal/eventfilter"),
		current("fanout", "internal/fanout"),
		current("health", "internal/health"),
		current("logdrain", "internal/logdrain"),
		current("notification", "internal/notification"),
		current("pubsub", "internal/pubsub"),
		current("queue", "internal/queue"),
		current("scheduler", "internal/scheduler", "internal/fanout", "internal/runs"),
		current("webhook", "internal/webhook"),
		// worker becomes part of runs, which may import dispatch.
		current("worker", "internal/worker", "internal/dispatch"),
	}
}

func toolUnits() []Unit {
	tool := func(name string) Unit {
		return Unit{Name: name, Dir: "internal/" + name, Kind: KindTool}
	}
	return []Unit{
		tool("coveragecheck"),
		tool("depguardcheck"),
		tool("docscheck"),
		tool("gostmtlint"),
		tool("migrationlint"),
		tool("runstatelint"),
		tool("skiplocklint"),
	}
}

// clientUnits are the clients of Strait's protocols that live in this module: code a customer would run, which
// the tests and the shared vectors drive. No server package imports one, and one imports no server package: only
// the signing helpers of crypto, which the server signs with too.
func clientUnits() []Unit {
	return []Unit{
		{Name: "workflowclient", Dir: "internal/workflowclient", Kind: KindTool, Imports: []string{"internal/crypto"}},
	}
}

// ExemptDirs are the directories no import rule applies to: the end-to-end,
// load and crash suites, and the generated protocol code. Test files are exempt
// everywhere.
func ExemptDirs() []string {
	return []string{"internal/crash", "internal/e2e", "internal/loadtest", protoDir}
}

// WiringFiles are the files of cmd/strait that connect dependencies and may use
// the store and the database driver. The rest of cmd/strait may not.
func WiringFiles() []string {
	return []string{
		"cmd/strait/engine_workers.go",
		"cmd/strait/gateway_workers.go",
		"cmd/strait/main.go",
		"cmd/strait/migrate.go",
		"cmd/strait/pools.go",
		"cmd/strait/services.go",
		"cmd/strait/ticker.go",
	}
}

// openShared lists the shared packages a unit of this kind may import without
// naming them.
func openShared(u Unit) []string {
	switch u.Kind {
	case KindModule:
		if u.Pure {
			return []string{"internal/domain", "internal/errors"}
		}
		return sharedDirs
	case KindCurrent:
		return sharedDirs
	case KindShared, KindTool:
		return nil
	default:
		return nil
	}
}

// allowedImport is one entry of a rule's allow list: an exact import path, or a
// path ending in "/" that admits everything below it.
type allowedImport struct {
	path   string
	prefix bool
}

func (a allowedImport) matches(imp string) bool {
	if a.prefix {
		return strings.HasPrefix(imp, a.path)
	}
	return imp == a.path
}

// pattern is the entry in depguard's syntax, where a trailing "$" means exact.
func (a allowedImport) pattern() string {
	if a.prefix {
		return a.path
	}
	return a.path + "$"
}

// Permits reports whether the rules alone let the unit import imp. Imports from
// outside the module are permitted, except the database driver and, for a pure
// unit, the standard library packages that do I/O.
func (u Unit) Permits(imp string) bool {
	switch {
	case imp == modulePath || strings.HasPrefix(imp, modulePath+"/"):
		return slices.ContainsFunc(u.allowed(), func(a allowedImport) bool { return a.matches(imp) })
	case strings.HasPrefix(imp, pgxPrefix):
		return u.Driver
	case u.Pure:
		return !slices.ContainsFunc(impureStdlib(), func(a allowedImport) bool { return a.matches(imp) })
	default:
		return true
	}
}

// allowed returns what the unit may import by the rules alone, without the
// allow-list.
func (u Unit) allowed() []allowedImport {
	exact := func(dir string) allowedImport { return allowedImport{path: modulePath + "/" + dir} }
	below := func(dir string) allowedImport { return allowedImport{path: modulePath + "/" + dir + "/", prefix: true} }

	// A unit always reaches its own package and the packages under it.
	out := []allowedImport{exact(u.Dir), below(u.Dir)}
	for _, dir := range openShared(u) {
		out = append(out, exact(dir))
	}
	if !u.Pure && (u.Kind == KindModule || u.Kind == KindCurrent) {
		out = append(out, exact(protoDir+"/workerv1"))
	}
	for _, dir := range u.Imports {
		out = append(out, exact(dir))
	}
	slices.SortFunc(out, func(a, b allowedImport) int { return strings.Compare(a.pattern(), b.pattern()) })
	return slices.Compact(out)
}

// impureStdlib are the standard library packages a pure unit may not import.
func impureStdlib() []allowedImport {
	return []allowedImport{
		{path: "database/sql"},
		{path: "net"},
		{path: "net/http"},
		{path: "net/http/", prefix: true},
		{path: "os"},
		{path: "os/exec"},
	}
}

// unitFor returns the unit that covers file, a slash separated path relative to
// the module root. The deepest directory wins.
func unitFor(units []Unit, file string) (Unit, bool) {
	var best Unit
	found := false
	for _, u := range units {
		if !within(file, u.Dir) {
			continue
		}
		if !found || len(u.Dir) > len(best.Dir) {
			best, found = u, true
		}
	}
	return best, found
}

func within(file, dir string) bool {
	return strings.HasPrefix(file, dir+"/")
}

// Exempt reports whether no import rule applies to file.
func Exempt(file string) bool {
	if strings.HasSuffix(file, "_test.go") {
		return true
	}
	return slices.ContainsFunc(ExemptDirs(), func(dir string) bool { return within(file, dir) })
}
