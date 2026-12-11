package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
)

const (
	baselineLabel = "master"
	// regressionThreshold is the relative change in the wrong direction that
	// makes a figure a finding. Rounds on a shared machine vary by less.
	regressionThreshold = 0.10
	// millisecondFloor is the absolute change under which a latency change is
	// noise whatever its ratio.
	millisecondFloor = 5.0
	// spreadRatio is how far apart two rounds are before the table shows both.
	spreadRatio = 1.5
)

// metricRow is one figure of one result. Better is 1 when a larger value is
// better, -1 when a smaller one is, and 0 for a figure that is only reported.
type metricRow struct {
	Name   string
	Unit   string
	Value  float64
	Better int
	MinAbs float64
}

// rowSummary is one figure across the binaries, each the median of its rounds.
type rowSummary struct {
	Name   string
	Unit   string
	Better int
	MinAbs float64
	Values map[string]float64
	// Low and High are the smallest and largest round of each binary.
	Low  map[string]float64
	High map[string]float64
}

type scenarioSummary struct {
	Name   string
	Title  string
	Rows   []rowSummary
	Rounds map[string]int
	// Failed holds the failure notes of runs left out of the medians.
	Failed map[string][]string
	Notes  map[string][]string
}

type finding struct {
	Scenario  string
	Metric    string
	Baseline  float64
	Candidate float64
	ChangePct float64
	Binary    string
	Unit      string
}

type summary struct {
	Baseline  string
	Binaries  []string
	VCPU      int
	Scenarios []scenarioSummary
	Findings  []finding
}

// betterByValue says which direction is better for the scenario values that
// have one; every other value is only reported.
var betterByValue = map[string]int{
	"goodput_per_sec":               1,
	"completed_during_load_per_sec": 1,
	"never_started":                 -1,
	"steps_never_started":           -1,
	"backlog_at_load_end":           -1,
	"drain_secs_after_load":         -1,
	"stalled":                       -1,
	"failed_requests":               -1,
}

// rowsOf lists the figures of one result in the order the report prints them.
func rowsOf(r result) []metricRow {
	rows := make([]metricRow, 0, 6+2*len(r.Latencies)+12+len(r.Values))
	rows = append(rows, []metricRow{
		{Name: "triggers accepted per second", Unit: "/s", Value: r.TriggersPerSec, Better: 1},
		{Name: "runs completed per second", Unit: "/s", Value: r.CompletedPerSec, Better: 1},
		{Name: "runs completed", Value: float64(r.RunsCompleted), Better: 1},
		{Name: "runs not completed", Value: float64(r.RunsNotComplete), Better: -1},
		{Name: "error rate", Unit: "%", Value: 100 * r.ErrorRate, Better: -1},
		{Name: "429 rate", Unit: "%", Value: 100 * r.Rate429, Better: -1},
	}...)
	names := make([]string, 0, len(r.Latencies))
	for name, l := range r.Latencies {
		if l.N > 0 {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		l := r.Latencies[name]
		label := strings.ReplaceAll(name, "_", " ")
		rows = append(rows,
			metricRow{Name: label + " p50", Unit: "ms", Value: l.P50, Better: -1, MinAbs: millisecondFloor},
			metricRow{Name: label + " p99", Unit: "ms", Value: l.P99, Better: -1, MinAbs: millisecondFloor},
		)
	}
	rows = append(rows,
		metricRow{Name: "statements per run", Value: r.StatementsPerRun, Better: -1},
		metricRow{Name: "commits per run", Value: r.CommitsPerRun, Better: -1},
		metricRow{Name: "WAL bytes per run", Unit: "B", Value: r.WALBytesPerRun, Better: -1},
		metricRow{Name: "server CPU per run", Unit: "ms", Value: r.ServerCPUPerRun, Better: -1},
		metricRow{Name: "Postgres CPU per run", Unit: "ms", Value: r.PostgresCPUPerRun, Better: -1},
		metricRow{Name: "server CPU, share of one core", Unit: "%", Value: r.ServerCPUPct},
		metricRow{Name: "Postgres CPU, share of one core", Unit: "%", Value: r.PostgresCPUPct},
		metricRow{Name: "load generator CPU, share of one core", Unit: "%", Value: r.HarnessCPUPct},
		metricRow{Name: "peak connections", Value: float64(r.PeakConnections)},
		metricRow{Name: "average connections", Value: r.AvgConnections},
		metricRow{Name: "server memory", Unit: "MB", Value: r.ServerRSSMB},
		metricRow{Name: "duplicate endpoint calls", Value: float64(r.Duplicates), Better: -1},
	)
	values := make([]string, 0, len(r.Values))
	for name := range r.Values {
		values = append(values, name)
	}
	sort.Strings(values)
	for _, name := range values {
		rows = append(rows, metricRow{Name: strings.ReplaceAll(name, "_", " "), Value: r.Values[name], Better: betterByValue[name]})
	}
	return rows
}

func failureNotes(r result) []string {
	var notes []string
	for _, n := range r.Notes {
		if strings.HasPrefix(n, "failed:") {
			notes = append(notes, n)
		}
	}
	return notes
}

// buildSummary groups results by scenario and binary, takes the median of
// each figure across rounds, and lists the figures where a binary is worse
// than the baseline by more than the threshold.
func buildSummary(results []result) summary {
	s := summary{}
	labels := map[string]bool{}
	for i := range results {
		labels[results[i].Binary] = true
		s.VCPU = max(s.VCPU, results[i].VCPU)
	}
	s.Binaries = make([]string, 0, len(labels))
	for l := range labels {
		s.Binaries = append(s.Binaries, l)
	}
	sort.Strings(s.Binaries)
	if len(s.Binaries) == 0 {
		return s
	}
	s.Baseline = s.Binaries[0]
	if labels[baselineLabel] {
		s.Baseline = baselineLabel
	}
	s.Binaries = append([]string{s.Baseline}, slices.DeleteFunc(s.Binaries, func(l string) bool { return l == s.Baseline })...)

	titles := map[string]string{}
	order := map[string]int{}
	for i, sc := range allScenarios() {
		titles[sc.Name] = sc.Title
		order[sc.Name] = i
	}
	byScenario := map[string][]result{}
	for i := range results {
		byScenario[results[i].Scenario] = append(byScenario[results[i].Scenario], results[i])
	}
	names := make([]string, 0, len(byScenario))
	for n := range byScenario {
		names = append(names, n)
	}
	sort.Slice(names, func(i, j int) bool {
		oi, iok := order[names[i]]
		oj, jok := order[names[j]]
		if iok && jok {
			return oi < oj
		}
		return names[i] < names[j]
	})
	for _, name := range names {
		ss := summarizeScenario(name, titles[name], byScenario[name], s.Binaries)
		s.Scenarios = append(s.Scenarios, ss)
		s.Findings = append(s.Findings, findingsOf(ss, s.Baseline, s.Binaries)...)
	}
	return s
}

func summarizeScenario(name, title string, results []result, binaries []string) scenarioSummary {
	ss := scenarioSummary{
		Name: name, Title: title,
		Rounds: map[string]int{}, Failed: map[string][]string{}, Notes: map[string][]string{},
	}
	samples := map[string]map[string][]float64{}
	meta := map[string]metricRow{}
	var rowOrder []string
	for _, binary := range binaries {
		for i := range results {
			r := &results[i]
			if r.Binary != binary {
				continue
			}
			if failed := failureNotes(*r); len(failed) > 0 {
				ss.Failed[binary] = append(ss.Failed[binary], failed...)
				continue
			}
			ss.Rounds[binary]++
			ss.Notes[binary] = append(ss.Notes[binary], r.Notes...)
			for _, row := range rowsOf(*r) {
				if _, seen := meta[row.Name]; !seen {
					meta[row.Name] = row
					rowOrder = append(rowOrder, row.Name)
				}
				if samples[row.Name] == nil {
					samples[row.Name] = map[string][]float64{}
				}
				samples[row.Name][binary] = append(samples[row.Name][binary], row.Value)
			}
		}
	}
	for _, rowName := range rowOrder {
		m := meta[rowName]
		row := rowSummary{Name: rowName, Unit: m.Unit, Better: m.Better, MinAbs: m.MinAbs, Values: map[string]float64{}, Low: map[string]float64{}, High: map[string]float64{}}
		for binary, vals := range samples[rowName] {
			row.Values[binary] = median(vals)
			row.Low[binary], row.High[binary] = slices.Min(vals), slices.Max(vals)
		}
		if reportable(row) {
			ss.Rows = append(ss.Rows, row)
		}
	}
	return ss
}

// reportable drops a figure that is zero for every binary and says nothing.
func reportable(row rowSummary) bool {
	for _, v := range row.Values {
		if v != 0 {
			return true
		}
	}
	return slices.Contains([]string{"triggers accepted per second", "runs completed per second", "runs completed"}, row.Name)
}

// isWorse reports whether moving from base to cand is a move in the wrong
// direction large enough to count.
func isWorse(row rowSummary, base, cand float64) bool {
	if base == 0 || row.Better == 0 || absFloat(cand-base) < row.MinAbs {
		return false
	}
	change := (cand - base) / base
	return (row.Better > 0 && change < -regressionThreshold) || (row.Better < 0 && change > regressionThreshold)
}

// findingsOf lists the figures where a binary is worse than the baseline.
func findingsOf(ss scenarioSummary, baseline string, binaries []string) []finding {
	var out []finding
	for _, row := range ss.Rows {
		base, ok := row.Values[baseline]
		if !ok {
			continue
		}
		for _, binary := range binaries {
			cand, ok := row.Values[binary]
			if binary == baseline || !ok || !isWorse(row, base, cand) {
				continue
			}
			out = append(out, finding{
				Scenario: ss.Name, Metric: row.Name, Baseline: base, Candidate: cand,
				ChangePct: 100 * (cand - base) / base, Binary: binary, Unit: row.Unit,
			})
		}
	}
	return out
}

func absFloat(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

// loadResults reads every result file in dir.
func loadResults(dir string) ([]result, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*__*__r*.json"))
	if err != nil {
		return nil, fmt.Errorf("list results in %s: %w", dir, err)
	}
	sort.Strings(files)
	results := make([]result, 0, len(files))
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", f, err)
		}
		var r result
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, fmt.Errorf("decode %s: %w", f, err)
		}
		results = append(results, r)
	}
	return results, nil
}

func formatValue(unit string, v float64) string {
	switch {
	case unit == "%" || (v != 0 && absFloat(v) < 10):
		return fmt.Sprintf("%.2f", v)
	case absFloat(v) < 1000:
		return fmt.Sprintf("%.1f", v)
	default:
		return fmt.Sprintf("%.0f", v)
	}
}

// spread returns " (low to high)" when the rounds of a binary differ widely,
// so a median that hides a bimodal figure shows it.
func spread(row rowSummary, binary string) string {
	low, high := row.Low[binary], row.High[binary]
	if high == 0 || (low != 0 && high/low < spreadRatio) {
		return ""
	}
	return " (" + formatValue(row.Unit, low) + " to " + formatValue(row.Unit, high) + ")"
}

func withUnit(unit, text string) string {
	switch unit {
	case "", "%", "/s", "B":
		return text
	}
	return text + " " + unit
}

func changeCell(row rowSummary, base float64, haveBase bool, cand float64, haveCand bool) string {
	if !haveBase || !haveCand {
		return "n/a"
	}
	if base == 0 {
		if cand == 0 {
			return "0.0%"
		}
		return "n/a"
	}
	text := fmt.Sprintf("%+.1f%%", 100*(cand-base)/base)
	if isWorse(row, base, cand) {
		return "**" + text + " worse**"
	}
	return text
}

// writeMarkdown prints the summary table, one table per scenario, and the
// findings.
func writeMarkdown(w io.Writer, s summary) {
	fmt.Fprintf(w, "# System benchmark\n\nBaseline: %s. Machine: %d vCPU. Each figure is the median of its rounds.\n\n", s.Baseline, s.VCPU)
	fmt.Fprintln(w, "## Summary")
	fmt.Fprintln(w)
	header := make([]string, 1, 1+2*len(s.Binaries))
	header[0] = "Scenario"
	for _, b := range s.Binaries {
		header = append(header, b+" runs/s", b+" start p99")
	}
	fmt.Fprintf(w, "| %s |\n|%s\n", strings.Join(header, " | "), strings.Repeat("---|", len(header)))
	for _, ss := range s.Scenarios {
		cells := make([]string, 1, 1+2*len(s.Binaries))
		cells[0] = ss.Name
		for _, b := range s.Binaries {
			cells = append(cells, summaryCell(ss, "runs completed per second", b), summaryCell(ss, startRowName(ss), b))
		}
		fmt.Fprintf(w, "| %s |\n", strings.Join(cells, " | "))
	}
	fmt.Fprintln(w)
	for _, ss := range s.Scenarios {
		writeScenario(w, s, ss)
	}
	writeFindings(w, s)
}

// startRowName picks the start latency a scenario reports: trigger to start,
// or due to start for the schedules.
func startRowName(ss scenarioSummary) string {
	for _, name := range []string{"trigger to start p99", "due to start p99"} {
		for _, row := range ss.Rows {
			if row.Name == name {
				return name
			}
		}
	}
	return "trigger to start p99"
}

func summaryCell(ss scenarioSummary, rowName, binary string) string {
	for _, row := range ss.Rows {
		if row.Name != rowName {
			continue
		}
		if v, ok := row.Values[binary]; ok {
			return withUnit(row.Unit, formatValue(row.Unit, v))
		}
	}
	return "n/a"
}

func writeScenario(w io.Writer, s summary, ss scenarioSummary) {
	fmt.Fprintf(w, "## %s: %s\n\n", ss.Name, ss.Title)
	rounds := make([]string, 0, len(s.Binaries))
	for _, b := range s.Binaries {
		rounds = append(rounds, fmt.Sprintf("%s %d", b, ss.Rounds[b]))
	}
	fmt.Fprintf(w, "Rounds: %s.\n\n", strings.Join(rounds, ", "))
	for _, b := range s.Binaries {
		for _, f := range ss.Failed[b] {
			fmt.Fprintf(w, "- %s run failed and is left out: %s\n", b, strings.TrimPrefix(f, "failed: "))
		}
		for _, n := range dedupe(ss.Notes[b]) {
			fmt.Fprintf(w, "- %s: %s\n", b, n)
		}
	}
	fmt.Fprintln(w)
	header := append([]string{"Metric"}, s.Binaries...)
	if len(s.Binaries) > 1 {
		header = append(header, "Change")
	}
	fmt.Fprintf(w, "| %s |\n|%s\n", strings.Join(header, " | "), strings.Repeat("---|", len(header)))
	for _, row := range ss.Rows {
		cells := []string{row.Name}
		for _, b := range s.Binaries {
			if v, ok := row.Values[b]; ok {
				cells = append(cells, withUnit(row.Unit, formatValue(row.Unit, v))+spread(row, b))
			} else {
				cells = append(cells, "n/a")
			}
		}
		if len(s.Binaries) > 1 {
			base, haveBase := row.Values[s.Baseline]
			cand, haveCand := row.Values[s.Binaries[1]]
			cells = append(cells, changeCell(row, base, haveBase, cand, haveCand))
		}
		fmt.Fprintf(w, "| %s |\n", strings.Join(cells, " | "))
	}
	fmt.Fprintln(w)
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range in {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

func writeFindings(w io.Writer, s summary) {
	fmt.Fprintln(w, "## Findings")
	fmt.Fprintln(w)
	if len(s.Findings) == 0 {
		fmt.Fprintf(w, "No figure is worse than %s by more than %.0f%%.\n", s.Baseline, 100*regressionThreshold)
		return
	}
	for _, f := range s.Findings {
		fmt.Fprintf(w, "- %s: %s slower than %s on %s: %s against %s (%+.1f%%)\n",
			f.Scenario, f.Binary, s.Baseline, f.Metric,
			withUnit(f.Unit, formatValue(f.Unit, f.Candidate)), withUnit(f.Unit, formatValue(f.Unit, f.Baseline)), f.ChangePct)
	}
}

// renderReport reads the results in dir and writes them as markdown.
func renderReport(dir string, w io.Writer) error {
	results, err := loadResults(dir)
	if err != nil {
		return err
	}
	if len(results) == 0 {
		return errors.New("no results found in " + dir)
	}
	writeMarkdown(w, buildSummary(results))
	return nil
}
