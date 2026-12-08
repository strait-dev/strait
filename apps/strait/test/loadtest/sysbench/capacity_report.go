package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// roles maps a binary label to the column it takes in the report: A is the
// pre-v2 baseline, B is v2 before the P3 performance work, C is the v2 head.
var roles = []struct{ Role, Label string }{
	{"A", "master"},
	{"B", "v2-before"},
	{"C", "v2-head"},
}

// verdictTolerance is how far apart two figures must be before one is better.
const verdictTolerance = 0.10

// areaReport is one area as the dashboard reads it.
type areaReport struct {
	Area    string                   `json:"area"`
	Title   string                   `json:"title"`
	Unit    string                   `json:"unit"`
	Kind    string                   `json:"kind"`
	Configs map[string]*configReport `json:"configs"`
}

// configReport is one configuration of an area: the three binaries side by side.
type configReport struct {
	Cells map[string]*cellResult `json:"cells"`
	VsA   *comparison            `json:"c_vs_a,omitempty"`
	VsB   *comparison            `json:"c_vs_b,omitempty"`
}

// comparison is C against one other binary.
type comparison struct {
	Verdict string `json:"verdict"`
	// MaxLoadRatio is C's maximum sustainable load over the other's.
	MaxLoadRatio float64 `json:"max_load_ratio"`
	Why          string  `json:"why"`
}

// capacityReport is capacity.json.
type capacityReport struct {
	GeneratedAt string            `json:"generated_at"`
	Box         map[string]any    `json:"box"`
	Objective   map[string]any    `json:"objective"`
	Binaries    map[string]string `json:"binaries"`
	Areas       []*areaReport     `json:"areas"`
}

func loadCells(dir string) ([]*cellResult, error) {
	files, err := filepath.Glob(filepath.Join(dir, "cells", "*.json"))
	if err != nil {
		return nil, fmt.Errorf("list cells: %w", err)
	}
	sort.Strings(files)
	var cells []*cellResult
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", f, err)
		}
		var cr cellResult
		if err := json.Unmarshal(data, &cr); err != nil {
			return nil, fmt.Errorf("decode %s: %w", f, err)
		}
		cells = append(cells, &cr)
	}
	return cells, nil
}

// buildCapacity groups the cells by area and configuration and judges C
// against A and against B.
func buildCapacity(cells []*cellResult, commits map[string]string, memoryGB int) *capacityReport {
	rep := &capacityReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Box:         map[string]any{"memory_gb": memoryGB},
		Objective: map[string]any{
			"rate":  fmt.Sprintf("p99 trigger to start under %s, no errors, shed under %.0f%%, every accepted unit finished", sloStartP99, sloMaxShed*100),
			"burst": fmt.Sprintf("no errors, shed under %.0f%%, the whole batch finished within its budget (%s unless the area says otherwise)", sloMaxShed*100, defaultBurstBudget),
		},
		Binaries: map[string]string{},
	}
	for _, r := range roles {
		rep.Binaries[r.Role] = r.Label
		if sha := commits[r.Label]; sha != "" {
			rep.Binaries[r.Role] = r.Label + " " + sha
		}
	}
	byArea := map[string]*areaReport{}
	var names []string
	for _, cr := range cells {
		if cr.VCPU > 0 {
			rep.Box["vcpu"] = cr.VCPU
		}
		ar, ok := byArea[cr.Area]
		if !ok {
			ar = &areaReport{Area: cr.Area, Title: cr.Title, Unit: cr.Unit, Kind: cr.Kind, Configs: map[string]*configReport{}}
			byArea[cr.Area] = ar
			names = append(names, cr.Area)
		}
		cfg, ok := ar.Configs[cr.Config]
		if !ok {
			cfg = &configReport{Cells: map[string]*cellResult{}}
			ar.Configs[cr.Config] = cfg
		}
		for _, r := range roles {
			if r.Label == cr.Binary {
				cfg.Cells[r.Role] = cr
			}
		}
	}
	sort.Strings(names)
	for _, n := range names {
		ar := byArea[n]
		for _, cfg := range ar.Configs {
			cfg.VsA = compare(cfg.Cells["C"], cfg.Cells["A"])
			cfg.VsB = compare(cfg.Cells["C"], cfg.Cells["B"])
		}
		rep.Areas = append(rep.Areas, ar)
	}
	return rep
}

// usable reports whether a cell produced figures that can be compared.
func usable(c *cellResult) (bool, string) {
	switch {
	case c == nil:
		return false, "not run"
	case c.Skipped != "":
		return false, "not available: " + c.Skipped
	case c.Invalid != "":
		return false, "invalid: " + c.Invalid
	case c.Failed != "" && len(c.Steps) == 0:
		return false, "failed: " + c.Failed
	}
	return true, ""
}

// compare judges cell c against other: by the maximum sustainable load, and when
// that is equal by the p99 start latency at the common load.
func compare(c, other *cellResult) *comparison {
	if ok, why := usable(c); !ok {
		return &comparison{Verdict: "n/a", Why: "C " + why}
	}
	if ok, why := usable(other); !ok {
		return &comparison{Verdict: "n/a", Why: why}
	}
	cmp := &comparison{}
	switch {
	case other.MaxLoad == 0 && c.MaxLoad == 0:
		cmp.MaxLoadRatio = 1
	case other.MaxLoad == 0:
		// A ratio over nothing has no value; the verdict text says it.
		cmp.MaxLoadRatio = 0
	default:
		cmp.MaxLoadRatio = c.MaxLoad / other.MaxLoad
	}
	switch {
	case other.MaxLoad == 0 && c.MaxLoad > 0:
		cmp.Verdict, cmp.Why = "better", fmt.Sprintf("holds %s where the other column held no step", fnum(c.MaxLoad))
	case c.MaxLoad == 0 && other.MaxLoad > 0:
		cmp.Verdict, cmp.Why = "worse", fmt.Sprintf("holds no step where the other column holds %s", fnum(other.MaxLoad))
	case cmp.MaxLoadRatio > 1+verdictTolerance:
		cmp.Verdict, cmp.Why = "better", fmt.Sprintf("holds %.2gx the load", cmp.MaxLoadRatio)
	case cmp.MaxLoadRatio < 1-verdictTolerance:
		cmp.Verdict, cmp.Why = "worse", fmt.Sprintf("holds %.2gx the load", cmp.MaxLoadRatio)
	default:
		cmp.Verdict, cmp.Why = "same", "same maximum load"
		if c.Common != nil && other.Common != nil {
			key := primaryLatency(c.Area)
			cp, op := c.Common.Latencies[key].P99, other.Common.Latencies[key].P99
			switch {
			case cp > 0 && op > 0 && cp < op*(1-verdictTolerance) && op-cp > 5:
				cmp.Verdict, cmp.Why = "better", fmt.Sprintf("same maximum load, %s p99 %.0f ms against %.0f ms", key, cp, op)
			case cp > 0 && op > 0 && cp > op*(1+verdictTolerance) && cp-op > 5:
				cmp.Verdict, cmp.Why = "worse", fmt.Sprintf("same maximum load, %s p99 %.0f ms against %.0f ms", key, cp, op)
			}
		}
	}
	return cmp
}

func writeCapacity(rep *capacityReport, jsonPath, mdPath string) error {
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal capacity: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(jsonPath), 0o755); err != nil {
		return fmt.Errorf("create %s: %w", filepath.Dir(jsonPath), err)
	}
	if err := os.WriteFile(jsonPath, append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", jsonPath, err)
	}
	f, err := os.Create(mdPath)
	if err != nil {
		return fmt.Errorf("create %s: %w", mdPath, err)
	}
	defer f.Close()
	if err := renderCapacityMarkdown(rep, f); err != nil {
		return err
	}
	// The notes are written by hand after a run: the decisions, the gaps and the
	// ranked next improvements. They stay next to the report and follow it.
	notes, err := os.ReadFile(filepath.Join(filepath.Dir(mdPath), "capacity-notes.md"))
	switch {
	case err == nil:
		_, err = f.Write(append([]byte("\n"), notes...))
		return err
	case os.IsNotExist(err):
		return nil
	}
	return fmt.Errorf("read capacity notes: %w", err)
}

func fnum(v float64) string {
	switch {
	case v == 0:
		return "0"
	case v == math.Trunc(v) && v < 1e9:
		return fmt.Sprintf("%.0f", v)
	case v >= 1000:
		return fmt.Sprintf("%.0f", v)
	case v >= 100:
		return fmt.Sprintf("%.0f", v)
	case v >= 10:
		return fmt.Sprintf("%.1f", v)
	}
	return fmt.Sprintf("%.2f", v)
}

// cellFigure reads one figure from a cell, "n/a" when the cell has none.
func cellFigure(c *cellResult, read func(*cellResult) (float64, bool)) string {
	if ok, _ := usable(c); !ok {
		return "n/a"
	}
	v, ok := read(c)
	if !ok {
		return "n/a"
	}
	return fnum(v)
}

func change(c, other *cellResult, read func(*cellResult) (float64, bool)) string {
	if ok, _ := usable(c); !ok {
		return "n/a"
	}
	if ok, _ := usable(other); !ok {
		return "n/a"
	}
	cv, ok1 := read(c)
	ov, ok2 := read(other)
	if !ok1 || !ok2 || ov == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%+.0f%%", 100*(cv-ov)/ov)
}

type figure struct {
	Name string
	Read func(*cellResult) (float64, bool)
}

func commonStep(c *cellResult) *stepOut { return c.Common }

// primaryLatency names the latency an area's objective and verdict read: the
// wait from trigger to start for most areas, and what the area is about for
// the others.
func primaryLatency(area string) string {
	switch {
	case strings.HasPrefix(area, "07-"):
		return "resume"
	case strings.HasPrefix(area, "10-"):
		return "read"
	case strings.HasPrefix(area, "11-"):
		return "stream"
	}
	return "start"
}

var latencyLabels = map[string]string{
	"start":    "Start (trigger to the customer endpoint)",
	"resume":   "Resume (event send to next step start)",
	"read":     "Read (all routes)",
	"stream":   "Stream event (run ended to event received)",
	"handoff":  "Handoff (step or chained run behind its predecessor)",
	"delivery": "Delivery (customer answered to first webhook attempt)",
}

func latencyFigures(key string, quantiles ...string) []figure {
	out := make([]figure, 0, len(quantiles))
	for _, q := range quantiles {
		out = append(out, figure{Name: fmt.Sprintf("%s %s at common load (ms)", latencyLabels[key], q), Read: func(c *cellResult) (float64, bool) {
			s := commonStep(c)
			if s == nil || s.Latencies[key].N == 0 {
				return 0, false
			}
			l := s.Latencies[key]
			if q == "p50" {
				return l.P50, true
			}
			return l.P99, true
		}})
	}
	return out
}

// figuresFor is the rows of an area's table.
func figuresFor(area string) []figure {
	fs := []figure{
		{"Max sustainable load", func(c *cellResult) (float64, bool) { return c.MaxLoad, true }},
		{"Units per second completed at that load", func(c *cellResult) (float64, bool) { return c.MaxUnitsPerSec, true }},
	}
	fs = append(fs, latencyFigures(primaryLatency(area), "p50", "p99")...)
	if primaryLatency(area) != "start" {
		fs = append(fs, latencyFigures("start", "p99")...)
	}
	fs = append(fs, latencyFigures("handoff", "p99")...)
	fs = append(fs, latencyFigures("delivery", "p99")...)
	return append(fs,
		figure{"Statements per unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.Statements })
		}},
		figure{"Commits per unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.Commits })
		}},
		figure{"WAL bytes per unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.WALBytes })
		}},
		figure{"Postgres CPU ms per unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.PostgresCPUMs })
		}},
		figure{"Server CPU ms per unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.ServerCPUMs })
		}},
		figure{"Error rate at common load (%)", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.ErrorRate * 100 })
		}},
		figure{"Shed rate at common load (%)", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.ShedRate * 100 })
		}},
		figure{"Endpoint circuits open (a cell with any is invalid)", func(c *cellResult) (float64, bool) {
			n := 0
			for _, s := range c.Steps {
				n = max(n, s.OpenCircuits)
			}
			return float64(n), true
		}},
	)
}

// valueFigures is one row for each extra figure the cells of an area carry at
// the common load, such as how long the worker streams took to connect.
func valueFigures(cfg *configReport) []figure {
	seen := map[string]bool{}
	for _, c := range cfg.Cells {
		if c == nil || c.Common == nil {
			continue
		}
		for k := range c.Common.Values {
			seen[k] = true
		}
		for k := range c.Values {
			seen["cell:"+k] = true
		}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]figure, 0, len(keys))
	for _, k := range keys {
		out = append(out, figure{Name: strings.TrimPrefix(k, "cell:") + " (extra)", Read: func(c *cellResult) (float64, bool) {
			if name, ok := strings.CutPrefix(k, "cell:"); ok {
				v, found := c.Values[name]
				return v, found
			}
			if c.Common == nil {
				return 0, false
			}
			v, found := c.Common.Values[k]
			return v, found
		}})
	}
	return out
}

func pick(s *stepOut, read func(*stepOut) float64) (float64, bool) {
	if s == nil {
		return 0, false
	}
	return read(s), true
}

// brokenAt names the first step that missed the objective and why.
func brokenAt(c *cellResult) string {
	if ok, why := usable(c); !ok {
		return why
	}
	for _, s := range c.Steps {
		if !s.Held {
			return fmt.Sprintf("%g: %s", s.Load, s.Why)
		}
	}
	return "held every step"
}

func renderCapacityMarkdown(rep *capacityReport, w io.Writer) error {
	var b strings.Builder
	vcpu, _ := rep.Box["vcpu"].(int)
	fmt.Fprintf(&b, "# Capacity matrix\n\nGenerated %s on one box of %d vCPU and %v GB shared by the server, Postgres, Redis, the load generator and the customer endpoint. Read every figure as relative to the other columns, not as what a production node does.\n\n", rep.GeneratedAt, vcpu, rep.Box["memory_gb"])
	fmt.Fprintf(&b, "Columns: **A** is %s, **B** is %s, **C** is %s.\n\n", rep.Binaries["A"], rep.Binaries["B"], rep.Binaries["C"])
	fmt.Fprintf(&b, "Objective for a rate area: %v.\n\nObjective for a burst area: %v.\n\n", rep.Objective["rate"], rep.Objective["burst"])
	b.WriteString("A verdict compares the maximum sustainable load of C with the other column: better above +10%, worse below -10%, and when the maximum is the same, by start p99 at the common load. A cell with a tripped endpoint circuit is invalid and is not compared.\n\n")

	b.WriteString("## Summary\n\n")
	b.WriteString("| Area | Unit | A max | B max | C max | C vs A | C vs B |\n|---|---|---:|---:|---:|---|---|\n")
	for _, ar := range rep.Areas {
		cfg := ar.Configs["default"]
		if cfg == nil {
			continue
		}
		maxOf := func(role string) string {
			return cellFigure(cfg.Cells[role], func(c *cellResult) (float64, bool) { return c.MaxLoad, true })
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s |\n", ar.Title, ar.Unit,
			maxOf("A"), maxOf("B"), maxOf("C"), verdictText(cfg.VsA), verdictText(cfg.VsB))
	}
	b.WriteString("\n")

	for _, ar := range rep.Areas {
		fmt.Fprintf(&b, "## %s\n\nLoad unit: %s. Kind: %s.\n\n", ar.Title, ar.Unit, ar.Kind)
		for _, name := range []string{"default", "pool200"} {
			cfg := ar.Configs[name]
			if cfg == nil {
				continue
			}
			label := "Default configuration"
			if name == "pool200" {
				label = "Tuned: DB_MAX_CONNS=200"
			}
			fmt.Fprintf(&b, "### %s\n\n| Figure | A | B | C | C vs A | C vs B |\n|---|---:|---:|---:|---:|---:|\n", label)
			for _, f := range append(figuresFor(ar.Area), valueFigures(cfg)...) {
				fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s |\n", f.Name,
					cellFigure(cfg.Cells["A"], f.Read), cellFigure(cfg.Cells["B"], f.Read), cellFigure(cfg.Cells["C"], f.Read),
					change(cfg.Cells["C"], cfg.Cells["A"], f.Read), change(cfg.Cells["C"], cfg.Cells["B"], f.Read))
			}
			fmt.Fprintf(&b, "| Verdict | | | | %s | %s |\n", verdictText(cfg.VsA), verdictText(cfg.VsB))
			fmt.Fprintf(&b, "| First step that broke (load: reason) | %s | %s | %s | | |\n\n",
				brokenAt(cfg.Cells["A"]), brokenAt(cfg.Cells["B"]), brokenAt(cfg.Cells["C"]))
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func verdictText(c *comparison) string {
	if c == nil {
		return "n/a"
	}
	if c.Verdict == "n/a" {
		return "n/a (" + c.Why + ")"
	}
	return c.Verdict + " (" + c.Why + ")"
}

// renderCapacity reads the cells of dir and writes capacity.json and
// capacity.md into outDir.
func renderCapacity(dir, outDir string, commits []namedBinary, memoryGB int) error {
	cells, err := loadCells(dir)
	if err != nil {
		return err
	}
	byLabel := map[string]string{}
	for _, c := range commits {
		byLabel[c.Label] = c.Path
	}
	rep := buildCapacity(cells, byLabel, memoryGB)
	return writeCapacity(rep, filepath.Join(outDir, "capacity.json"), filepath.Join(outDir, "capacity.md"))
}
