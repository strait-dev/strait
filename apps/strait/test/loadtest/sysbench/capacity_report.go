package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// roles maps a binary label to the column it takes in the report: A is the
// pre-v2 baseline, B is v2 before the P3 performance work, C is v2 as it stood
// at the previous matrix and D is v2 as it stands now.
var roles = []struct{ Role, Label string }{
	{"A", "master"},
	{"B", "v2-before"},
	{"C", "v2-evening"},
	{"D", "v2-final"},
}

// headRole is the column the others are compared against.
const headRole = "D"

const (
	// verdictTolerance is how far apart two figures must be before one is better.
	verdictTolerance = 0.10
	// noisyRatio is how far apart the rounds of a column may be before it is noisy.
	noisyRatio = 2.0
	// noisyFloorMs is the p99 gap, in milliseconds, under which rounds are the
	// same whatever their ratio: 3 ms against 8 ms is a timer tick, not noise.
	noisyFloorMs = 10.0
)

// figureSpread is one figure over the rounds of a column.
type figureSpread struct {
	Median float64   `json:"median"`
	Min    float64   `json:"min"`
	Max    float64   `json:"max"`
	Values []float64 `json:"values"`
}

// columnSummary is one binary's rounds of a cell, reduced.
type columnSummary struct {
	Binary string `json:"binary"`
	// Rounds is how many rounds produced figures.
	Rounds int `json:"rounds"`
	// Noisy marks a column whose rounds disagree by more than 2x.
	Noisy    bool                    `json:"noisy"`
	NoisyWhy string                  `json:"noisy_why,omitempty"`
	Figures  map[string]figureSpread `json:"figures"`
}

// areaReport is one area as the dashboard reads it.
type areaReport struct {
	Area    string                   `json:"area"`
	Title   string                   `json:"title"`
	Unit    string                   `json:"unit"`
	Kind    string                   `json:"kind"`
	Configs map[string]*configReport `json:"configs"`
}

// configReport is one configuration of an area: the four binaries side by side.
type configReport struct {
	// Cells holds the round that stands for each column: the one with the median
	// maximum load.
	Cells   map[string]*cellResult    `json:"cells"`
	Columns map[string]*columnSummary `json:"columns"`
	VsA     *comparison               `json:"d_vs_a,omitempty"`
	VsB     *comparison               `json:"d_vs_b,omitempty"`
	VsC     *comparison               `json:"d_vs_c,omitempty"`
	// rounds holds every round of each column, in round order.
	rounds map[string][]*cellResult
}

// comparison is D against one other binary.
type comparison struct {
	Verdict string `json:"verdict"`
	// MaxLoadRatio is D's maximum sustainable load over the other's.
	MaxLoadRatio float64 `json:"max_load_ratio"`
	Why          string  `json:"why"`
	// Noisy says that a column of the comparison has rounds that disagree.
	Noisy bool `json:"noisy,omitempty"`
}

// chartRow is one column of one area at one configuration, flat so a chart can
// read it without walking the report.
type chartRow struct {
	Area   string `json:"area"`
	Title  string `json:"title"`
	Unit   string `json:"unit"`
	Config string `json:"config"`
	Column string `json:"column"`
	Binary string `json:"binary"`
	// Status is "ok", or why the column has no figures.
	Status  string                  `json:"status"`
	Rounds  int                     `json:"rounds"`
	Noisy   bool                    `json:"noisy"`
	Figures map[string]figureSpread `json:"figures,omitempty"`
}

// capacityReport is capacity.json.
type capacityReport struct {
	GeneratedAt string            `json:"generated_at"`
	Box         map[string]any    `json:"box"`
	Objective   map[string]any    `json:"objective"`
	Binaries    map[string]string `json:"binaries"`
	Areas       []*areaReport     `json:"areas"`
	// Chart is the maximum sustainable load and the key cost figures of every
	// column of every area, one row each.
	Chart []chartRow `json:"chart"`
}

func loadCells(dir string) ([]*cellResult, error) {
	files, err := filepath.Glob(filepath.Join(dir, "cells", "*.json"))
	if err != nil {
		return nil, fmt.Errorf("list cells: %w", err)
	}
	sort.Strings(files)
	var cells []*cellResult
	for _, f := range files {
		cr, err := loadCell(f)
		if err != nil {
			return nil, err
		}
		cells = append(cells, cr)
	}
	return cells, nil
}

func loadCell(path string) (*cellResult, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var cr cellResult
	if err := json.Unmarshal(data, &cr); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	return &cr, nil
}

// buildCapacity groups the cells by area, configuration and column, reduces the
// rounds of each column and judges D against A, B and C.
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
	tracks := map[string]bool{}
	for _, cr := range cells {
		if cr.VCPU > 0 {
			rep.Box["vcpu"] = cr.VCPU
		}
		if cr.StatementTrack != "" {
			tracks[cr.StatementTrack] = true
		}
		ar, ok := byArea[cr.Area]
		if !ok {
			ar = &areaReport{Area: cr.Area, Title: cr.Title, Unit: cr.Unit, Kind: cr.Kind, Configs: map[string]*configReport{}}
			byArea[cr.Area] = ar
			names = append(names, cr.Area)
		}
		cfg, ok := ar.Configs[cr.Config]
		if !ok {
			cfg = &configReport{
				Cells: map[string]*cellResult{}, Columns: map[string]*columnSummary{},
				rounds: map[string][]*cellResult{},
			}
			ar.Configs[cr.Config] = cfg
		}
		for _, r := range roles {
			if r.Label == cr.Binary {
				cfg.rounds[r.Role] = append(cfg.rounds[r.Role], cr)
			}
		}
	}
	switch len(tracks) {
	case 0:
	case 1:
		for track := range tracks {
			rep.Box["statement_track"] = track
		}
	default:
		rep.Box["statement_track"] = "mixed"
	}
	sort.Strings(names)
	for _, n := range names {
		ar := byArea[n]
		//nolint:nilaway // byArea has every name in names
		for _, cfg := range ar.Configs {
			cfg.reduce(ar.Area) //nolint:nilaway // byArea has every name in names
			cfg.VsA = cfg.judge("A")
			cfg.VsB = cfg.judge("B")
			cfg.VsC = cfg.judge("C")
		}
		rep.Chart = append(rep.Chart, chartRows(ar)...)
		for _, cfg := range ar.Configs {
			cfg.trim()
		}
		rep.Areas = append(rep.Areas, ar)
	}
	return rep
}

// reportLatencies are the latencies a step of the report keeps: the ones an
// objective reads. The stages of a start are in the column figures.
var reportLatencies = []string{"start", "handoff", "delivery", "read", "stream", "resume"}

// trim swaps the cell of each column for a copy small enough to keep in the
// repository: no repeat of the first step, no answer codes, only the latencies the
// objective reads, and the queue health without its readings. The recorded cells keep
// everything.
func (cfg *configReport) trim() {
	for role, c := range cfg.Cells {
		small := *c
		small.Common = nil
		small.Steps = make([]stepOut, len(c.Steps))
		for i := range c.Steps {
			step := c.Steps[i]
			step.Codes = nil
			step.Latencies = maps.Clone(step.Latencies)
			maps.DeleteFunc(step.Latencies, func(name string, _ latency) bool { return !slices.Contains(reportLatencies, name) })
			if step.Health != nil {
				health := *step.Health
				health.Samples = nil
				step.Health = &health
			}
			small.Steps[i] = step
		}
		cfg.Cells[role] = &small
	}
}

// reduce picks the round that stands for each column and summarizes its figures.
func (cfg *configReport) reduce(area string) {
	for role, rounds := range cfg.rounds {
		slices.SortStableFunc(rounds, func(a, b *cellResult) int { return a.Round - b.Round })
		cfg.Cells[role] = representative(rounds)
	}
	figures := append(figuresFor(area), valueFigures(cfg)...)
	for role, rounds := range cfg.rounds {
		sum := &columnSummary{Binary: rounds[0].Binary, Figures: map[string]figureSpread{}}
		sum.Rounds = len(usableRounds(rounds))
		sum.Noisy, sum.NoisyWhy = noisyColumn(rounds)
		for _, f := range figures {
			if sp, ok := columnSpread(rounds, f.Read); ok {
				sum.Figures[f.Key] = sp
			}
		}
		cfg.Columns[role] = sum
	}
}

// judge compares the head column with another one and marks the verdict noisy
// when a column of it is.
func (cfg *configReport) judge(role string) *comparison {
	cmp := compare(cfg.Cells[headRole], cfg.Cells[role])
	for _, r := range []string{headRole, role} {
		if col := cfg.Columns[r]; col != nil && col.Noisy {
			cmp.Noisy = true
		}
	}
	return cmp
}

// usableRounds are the rounds of a column that produced figures.
func usableRounds(rounds []*cellResult) []*cellResult {
	var out []*cellResult
	for _, c := range rounds {
		if ok, _ := usable(c); ok {
			out = append(out, c)
		}
	}
	return out
}

// representative is the round with the median maximum load, ties broken by the
// p99 start at the common load; a column with no usable round is stood for by its
// first, so the reason it has no figures shows.
func representative(rounds []*cellResult) *cellResult {
	good := slices.Clone(usableRounds(rounds))
	if len(good) == 0 {
		return rounds[0]
	}
	key := primaryLatency(good[0].Area)
	p99 := func(c *cellResult) float64 {
		if c.Common == nil {
			return 0
		}
		return c.Common.Latencies[key].P99
	}
	slices.SortStableFunc(good, func(a, b *cellResult) int {
		switch {
		case a.MaxLoad != b.MaxLoad:
			if a.MaxLoad < b.MaxLoad {
				return -1
			}
			return 1
		case p99(a) < p99(b):
			return -1
		case p99(a) > p99(b):
			return 1
		}
		return 0
	})
	return good[len(good)/2]
}

// noisyColumn reports whether the rounds of a column disagree by more than 2x in
// the maximum load, or in the p99 of the primary latency at the common load.
func noisyColumn(rounds []*cellResult) (noisy bool, reason string) {
	good := usableRounds(rounds)
	if len(good) < 2 {
		return false, ""
	}
	var why []string
	loads := make([]float64, 0, len(good))
	for _, c := range good {
		loads = append(loads, c.MaxLoad)
	}
	lo, hi := slices.Min(loads), slices.Max(loads)
	if hi > 0 && (lo == 0 || hi/lo > noisyRatio) {
		why = append(why, fmt.Sprintf("max load %s to %s", fnum(lo), fnum(hi)))
	}
	key := primaryLatency(good[0].Area)
	var p99s []float64
	for _, c := range good {
		if c.Common != nil && c.Common.Latencies[key].P99 > 0 {
			p99s = append(p99s, c.Common.Latencies[key].P99)
		}
	}
	if len(p99s) >= 2 {
		lo, hi := slices.Min(p99s), slices.Max(p99s)
		if hi/lo > noisyRatio && hi-lo > noisyFloorMs {
			why = append(why, fmt.Sprintf("%s p99 %s to %s ms", key, fnum(lo), fnum(hi)))
		}
	}
	return len(why) > 0, strings.Join(why, "; ")
}

func spreadOf(values []float64) figureSpread {
	if len(values) == 0 {
		return figureSpread{}
	}
	return figureSpread{Median: median(values), Min: slices.Min(values), Max: slices.Max(values), Values: slices.Clone(values)}
}

// spreadText is the median, and the lowest to the highest round when they differ.
func spreadText(s figureSpread) string {
	if s.Min == s.Max {
		return fnum(s.Median)
	}
	return fmt.Sprintf("%s (%s to %s)", fnum(s.Median), fnum(s.Min), fnum(s.Max))
}

// columnSpread reads one figure from every usable round of a column.
func columnSpread(rounds []*cellResult, read func(*cellResult) (float64, bool)) (figureSpread, bool) {
	var values []float64
	for _, c := range usableRounds(rounds) {
		if v, ok := read(c); ok {
			values = append(values, v)
		}
	}
	if len(values) == 0 {
		return figureSpread{}, false
	}
	return spreadOf(values), true
}

// chartKey says whether a figure is one the chart carries: the maximum load, the
// throughput, the latency the area is about, and the cost of a unit.
func chartKey(area, key string) bool {
	switch key {
	case "max_load", "units_per_sec", "start_p99_ms", "statements_per_unit", "commits_per_unit",
		"wal_bytes_per_unit", "postgres_cpu_ms_per_unit", "server_cpu_ms_per_unit":
		return true
	}
	primary := primaryLatency(area)
	if key == primary+"_p50_ms" || key == primary+"_p99_ms" {
		return true
	}
	return strings.HasPrefix(key, "stage_") && strings.HasSuffix(key, "_p99_ms")
}

func chartRows(ar *areaReport) []chartRow {
	configs := make([]string, 0, len(ar.Configs)) //nolint:nilaway // byArea has every name in names
	for name := range ar.Configs {
		configs = append(configs, name)
	}
	sort.Strings(configs)
	var rows []chartRow
	for _, name := range configs {
		cfg := ar.Configs[name]
		for _, r := range roles {
			row := chartRow{Area: ar.Area, Title: ar.Title, Unit: ar.Unit, Config: name, Column: r.Role, Binary: r.Label}
			rounds := cfg.rounds[r.Role] //nolint:nilaway // configs holds the keys of ar.Configs
			if len(rounds) == 0 {
				row.Status = "not run"
				rows = append(rows, row)
				continue
			}
			//nolint:nilaway // configs holds the keys of ar.Configs
			if ok, why := usable(cfg.Cells[r.Role]); !ok {
				row.Status = why
				rows = append(rows, row)
				continue
			}
			sum := cfg.Columns[r.Role]                                      //nolint:nilaway // a usable cell has rounds, and reduce fills Columns for each
			row.Status, row.Rounds, row.Noisy = "ok", sum.Rounds, sum.Noisy //nolint:nilaway // a usable cell has rounds, and reduce fills Columns for each
			row.Figures = map[string]figureSpread{}
			//nolint:nilaway // a usable cell has rounds, and reduce fills Columns for each
			for key, sp := range sum.Figures {
				if chartKey(ar.Area, key) {
					row.Figures[key] = sp
				}
			}
			rows = append(rows, row)
		}
	}
	return rows
}

// usable reports whether a cell produced figures that can be compared.
func usable(c *cellResult) (valid bool, reason string) {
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
		return &comparison{Verdict: "n/a", Why: headRole + " " + why}
	}
	if ok, why := usable(other); !ok {
		return &comparison{Verdict: "n/a", Why: why}
	}
	cmp := &comparison{}
	switch {
	case other.MaxLoad == 0 && c.MaxLoad == 0: //nolint:nilaway // compare returns early unless both cells are usable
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
		cmp.Verdict, cmp.Why = "worse", "holds no step where the other column holds "+fnum(other.MaxLoad)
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

// figureDigits is how many significant digits capacity.json keeps of a measured
// figure: more than a sandbox run can tell apart, and a file a person can open.
const figureDigits = 5

// roundFigures marshals v with every number cut to figureDigits significant
// digits.
func roundFigures(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var generic any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&generic); err != nil {
		return nil, err
	}
	return json.MarshalIndent(roundNumbers(generic), "", "  ")
}

func roundNumbers(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, x := range t {
			t[k] = roundNumbers(x)
		}
		return t
	case []any:
		for i, x := range t {
			t[i] = roundNumbers(x)
		}
		return t
	case json.Number:
		f, err := t.Float64()
		if err != nil || f == math.Trunc(f) {
			return t
		}
		return json.Number(strconv.FormatFloat(f, 'g', figureDigits, 64))
	}
	return v
}

func writeCapacity(rep *capacityReport, jsonPath, mdPath string) error {
	data, err := roundFigures(rep)
	if err != nil {
		return fmt.Errorf("marshal capacity: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(jsonPath), 0o750); err != nil {
		return fmt.Errorf("create %s: %w", filepath.Dir(jsonPath), err)
	}
	if err := os.WriteFile(jsonPath, append(data, '\n'), 0o600); err != nil {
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

// figureText is a figure of a column: the median of its rounds, with the range
// when they differ, "n/a" when no round has it.
func figureText(rounds []*cellResult, read func(*cellResult) (float64, bool)) string {
	sp, ok := columnSpread(rounds, read)
	if !ok {
		return "n/a"
	}
	return spreadText(sp)
}

// figureChange is the change of the median of a column against another one.
func figureChange(rounds, other []*cellResult, read func(*cellResult) (float64, bool)) string {
	cv, ok1 := columnSpread(rounds, read)
	ov, ok2 := columnSpread(other, read)
	if !ok1 || !ok2 || ov.Median == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%+.0f%%", 100*(cv.Median-ov.Median)/ov.Median)
}

type figure struct {
	Name string
	// Key names the figure in capacity.json.
	Key  string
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
	"start":                     "Start (trigger to the customer endpoint)",
	"resume":                    "Resume (event send to next step start)",
	"read":                      "Read (all routes)",
	"stream":                    "Stream event (run ended to event received)",
	"handoff":                   "Handoff (step or chained run behind its predecessor)",
	"delivery":                  "Delivery (customer answered to first webhook attempt)",
	"stage_trigger_to_queued":   "Stage: trigger to queued (the request, until the run row exists)",
	"stage_queued_to_claimed":   "Stage: queued to claimed (the wait for a claim)",
	"stage_claimed_to_endpoint": "Stage: claimed to endpoint (the dispatch to the customer)",
}

// stageKeys are the stages a start is split into, in order.
var stageKeys = []string{"stage_trigger_to_queued", "stage_queued_to_claimed", "stage_claimed_to_endpoint"}

func latencyFigures(key string, quantiles ...string) []figure {
	out := make([]figure, 0, len(quantiles))
	for _, q := range quantiles {
		out = append(out, figure{
			Name: fmt.Sprintf("%s %s at common load (ms)", latencyLabels[key], q),
			Key:  fmt.Sprintf("%s_%s_ms", key, q),
			Read: func(c *cellResult) (float64, bool) {
				s := commonStep(c)
				if s == nil || s.Latencies[key].N == 0 {
					return 0, false
				}
				l := s.Latencies[key]
				if q == "p50" {
					return l.P50, true
				}
				return l.P99, true
			},
		})
	}
	return out
}

// figuresFor is the rows of an area's table.
func figuresFor(area string) []figure {
	fs := []figure{
		{"Max sustainable load", "max_load", func(c *cellResult) (float64, bool) { return c.MaxLoad, true }},
		{"Units per second completed at that load", "units_per_sec", func(c *cellResult) (float64, bool) { return c.MaxUnitsPerSec, true }},
	}
	fs = append(fs, latencyFigures(primaryLatency(area), "p50", "p99")...)
	if primaryLatency(area) != "start" {
		fs = append(fs, latencyFigures("start", "p99")...)
	}
	for _, stage := range stageKeys {
		fs = append(fs, latencyFigures(stage, "p50", "p99")...)
	}
	fs = append(fs, latencyFigures("handoff", "p99")...)
	fs = append(fs, latencyFigures("delivery", "p99")...)
	return append(fs,
		figure{"Statements per unit", "statements_per_unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.Statements })
		}},
		figure{"Commits per unit", "commits_per_unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.Commits })
		}},
		figure{"WAL bytes per unit", "wal_bytes_per_unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.WALBytes })
		}},
		figure{"Postgres CPU ms per unit", "postgres_cpu_ms_per_unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.PostgresCPUMs })
		}},
		figure{"Server CPU ms per unit", "server_cpu_ms_per_unit", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.Cost.ServerCPUMs })
		}},
		figure{"Error rate at common load (%)", "error_rate_pct", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.ErrorRate * 100 })
		}},
		figure{"Shed rate at common load (%)", "shed_rate_pct", func(c *cellResult) (float64, bool) {
			return pick(commonStep(c), func(s *stepOut) float64 { return s.ShedRate * 100 })
		}},
		figure{"Endpoint circuits open (a cell with any is invalid)", "open_circuits", func(c *cellResult) (float64, bool) {
			n := 0
			for i := range c.Steps {
				n = max(n, c.Steps[i].OpenCircuits)
			}
			return float64(n), true
		}},
	)
}

// valueFigures is one row for each extra figure the cells of an area carry at
// the common load, such as how long the worker streams took to connect.
func valueFigures(cfg *configReport) []figure {
	seen := map[string]bool{}
	for _, rounds := range cfg.rounds {
		for _, c := range rounds {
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
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]figure, 0, len(keys))
	for _, k := range keys {
		name := strings.TrimPrefix(k, "cell:")
		out = append(out, figure{Name: name + " (extra)", Key: "extra_" + name, Read: func(c *cellResult) (float64, bool) {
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
	//nolint:nilaway // usable is false for a nil cell
	for i := range c.Steps {
		if s := &c.Steps[i]; !s.Held {
			return fmt.Sprintf("%g: %s", s.Load, s.Why)
		}
	}
	return "held every step"
}

// roundsText says how many rounds a column has, and why it is noisy when it is.
func roundsText(col *columnSummary) string {
	if col == nil {
		return "n/a"
	}
	if col.Noisy {
		return fmt.Sprintf("%d, noisy (%s)", col.Rounds, col.NoisyWhy)
	}
	return strconv.Itoa(col.Rounds)
}

// maxText is the maximum sustainable load of a column for the summary table.
func maxText(cfg *configReport, role string) string {
	rounds := cfg.rounds[role]
	if len(usableRounds(rounds)) == 0 {
		if ok, why := usable(cfg.Cells[role]); !ok {
			return why
		}
		return "n/a"
	}
	text := figureText(rounds, func(c *cellResult) (float64, bool) { return c.MaxLoad, true })
	if cfg.Columns[role] != nil && cfg.Columns[role].Noisy {
		text += " noisy"
	}
	return text
}

func renderCapacityMarkdown(rep *capacityReport, w io.Writer) error {
	var b strings.Builder
	vcpu, _ := rep.Box["vcpu"].(int)
	fmt.Fprintf(&b, "# Capacity matrix\n\nGenerated %s on one box of %d vCPU and %v GB shared by the server, Postgres, Redis, the load generator and the customer endpoint. Read every figure as relative to the other columns, not as what a production node does.\n\n", rep.GeneratedAt, vcpu, rep.Box["memory_gb"])
	fmt.Fprintf(&b, "Columns: **A** is %s, **B** is %s, **C** is %s, **D** is %s.\n\n", rep.Binaries["A"], rep.Binaries["B"], rep.Binaries["C"], rep.Binaries["D"])
	fmt.Fprintf(&b, "Objective for a rate area: %v.\n\nObjective for a burst area: %v.\n\n", rep.Objective["rate"], rep.Objective["burst"])
	b.WriteString("A verdict compares the maximum sustainable load of D with the other column: better above +10%, worse below -10%, and when the maximum is the same, by start p99 at the common load. A cell with a tripped endpoint circuit is invalid and is not compared.\n\n")
	b.WriteString("Every cell is measured in rounds, each on a fresh database and server. A figure is the median of the rounds, with the lowest to the highest in brackets when they differ. A column is noisy when its rounds disagree by more than 2x in maximum load, or by more than 2x and 10 ms in the p99 of the latency the area is about; a verdict that reads a noisy column says so.\n\n")
	switch rep.Box["statement_track"] {
	case "top":
		b.WriteString("Postgres counted with pg_stat_statements.track=top, so statements are counted per client round trip and the statements a function runs inside one are not counted.\n\n")
	case "all":
		b.WriteString("Postgres counted with pg_stat_statements.track=all, so the statements a function runs inside one statement are counted too.\n\n")
	case "mixed":
		b.WriteString("The cells were counted with different pg_stat_statements settings, so their statement counts do not compare.\n\n")
	}

	b.WriteString("## Summary\n\n")
	b.WriteString("| Area | Unit | A max | B max | C max | D max | D vs A | D vs B | D vs C |\n|---|---|---:|---:|---:|---:|---|---|---|\n")
	for _, ar := range rep.Areas {
		cfg := ar.Configs["default"]
		if cfg == nil {
			continue
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", ar.Title, ar.Unit,
			maxText(cfg, "A"), maxText(cfg, "B"), maxText(cfg, "C"), maxText(cfg, "D"),
			verdictText(cfg.VsA), verdictText(cfg.VsB), verdictText(cfg.VsC))
	}
	b.WriteString("\n")

	b.WriteString("## Cost per unit at the common load\n\nThe first step of every ladder is the load all columns share. Statements are per unit of that step; CPU is Postgres CPU milliseconds per unit.\n\n")
	b.WriteString("| Area | Statements A | Statements B | Statements C | Statements D | PG CPU ms A | PG CPU ms B | PG CPU ms C | PG CPU ms D |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, ar := range rep.Areas {
		cfg := ar.Configs["default"]
		if cfg == nil {
			continue
		}
		cost := func(role, key string) string {
			if col := cfg.Columns[role]; col != nil {
				if sp, ok := col.Figures[key]; ok {
					return fnum(sp.Median)
				}
			}
			return "n/a"
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", ar.Title,
			cost("A", "statements_per_unit"), cost("B", "statements_per_unit"), cost("C", "statements_per_unit"), cost("D", "statements_per_unit"),
			cost("A", "postgres_cpu_ms_per_unit"), cost("B", "postgres_cpu_ms_per_unit"), cost("C", "postgres_cpu_ms_per_unit"), cost("D", "postgres_cpu_ms_per_unit"))
	}
	b.WriteString("\n")

	renderHealth(rep, &b)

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
			fmt.Fprintf(&b, "### %s\n\n| Figure | A | B | C | D | D vs A | D vs B | D vs C |\n|---|---:|---:|---:|---:|---:|---:|---:|\n", label)
			for _, f := range append(figuresFor(ar.Area), valueFigures(cfg)...) {
				texts := make([]string, 0, len(roles))
				for _, r := range roles {
					texts = append(texts, figureText(cfg.rounds[r.Role], f.Read))
				}
				if !slices.ContainsFunc(texts, func(t string) bool { return t != "n/a" }) {
					continue
				}
				head := cfg.rounds[headRole]
				fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s |\n", f.Name,
					texts[0], texts[1], texts[2], texts[3],
					figureChange(head, cfg.rounds["A"], f.Read), figureChange(head, cfg.rounds["B"], f.Read), figureChange(head, cfg.rounds["C"], f.Read))
			}
			fmt.Fprintf(&b, "| Rounds measured | %s | %s | %s | %s | | | |\n", roundsText(cfg.Columns["A"]), roundsText(cfg.Columns["B"]),
				roundsText(cfg.Columns["C"]), roundsText(cfg.Columns["D"]))
			fmt.Fprintf(&b, "| Verdict | | | | | %s | %s | %s |\n", verdictText(cfg.VsA), verdictText(cfg.VsB), verdictText(cfg.VsC))
			fmt.Fprintf(&b, "| First step that broke (load: reason) | %s | %s | %s | %s | | | |\n\n",
				brokenAt(cfg.Cells["A"]), brokenAt(cfg.Cells["B"]), brokenAt(cfg.Cells["C"]), brokenAt(cfg.Cells["D"]))
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// healthColumns are the queue health numbers of the report's table. capacity.json has all of them.
var healthColumns = []struct{ title, metric string }{
	{"Run rows dead", "runs.dead_ratio"},
	{"Slot rows dead", "run_slots.dead"},
	{"Oldest snapshot (s)", "xmin.age_secs"},
	{"Unread ticks", "pgque.tick_lag"},
	{"Events in a batch", "pgque.batch_events"},
	{"Wait for a claim p99 (ms)", "queue.wait_p99_ms"},
}

// renderHealth writes how the tables and the queue of D moved over the highest load it held: the
// median of the first third of the readings, then of the last.
func renderHealth(rep *capacityReport, b *strings.Builder) {
	var rows []string
	for _, ar := range rep.Areas {
		cfg := ar.Configs["default"]
		if cfg == nil || cfg.Cells[headRole] == nil {
			continue
		}
		var held *stepOut
		for i := range cfg.Cells[headRole].Steps {
			if s := &cfg.Cells[headRole].Steps[i]; s.Held && s.Health != nil {
				held = s
			}
		}
		if held == nil {
			continue
		}
		var row strings.Builder
		fmt.Fprintf(&row, "| %s | %s |", ar.Title, fnum(held.Load))
		for _, c := range healthColumns {
			if trend, ok := held.Health.Metrics[c.metric]; ok {
				fmt.Fprintf(&row, " %s to %s |", fnum(trend.First), fnum(trend.Last))
			} else {
				row.WriteString(" n/a |")
			}
		}
		verdict := held.Health.Verdict
		if len(held.Health.Failures) > 0 {
			verdict += ": " + strings.Join(held.Health.Failures, "; ")
		}
		rows = append(rows, row.String()+" "+verdict+" |\n")
	}
	if len(rows) == 0 {
		return
	}
	b.WriteString("## Queue health\n\nHow the tables and the queue of D moved over the highest load each area held. [queue-health.md](queue-health.md) says how to read the numbers, and capacity.json has the rest of them.\n\n| Area | Load |")
	for _, c := range healthColumns {
		b.WriteString(" " + c.title + " |")
	}
	b.WriteString(" Verdict |\n|---|---:|" + strings.Repeat("---:|", len(healthColumns)) + "---|\n" + strings.Join(rows, "") + "\n")
}

func verdictText(c *comparison) string {
	if c == nil {
		return "n/a"
	}
	if c.Verdict == "n/a" {
		return "n/a (" + c.Why + ")"
	}
	text := c.Verdict + " (" + c.Why + ")"
	if c.Noisy {
		text += " noisy"
	}
	return text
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
