package diag

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"
)

// Report is what one window recorded.
type Report struct {
	Label    string `json:"label,omitempty"`
	Database string `json:"database"`
	// Window is the length of the window in seconds.
	Window float64 `json:"window_secs"`
	// Runs is the run count per-run figures divide by.
	Runs       int         `json:"runs"`
	Waits      WaitSummary `json:"waits"`
	Statements []Statement `json:"statements,omitempty"`
	Profiles   []Profile   `json:"profiles,omitempty"`
	// Notes are the parts that could not be recorded and why.
	Notes []string `json:"notes,omitempty"`
}

// TotalCallsPerRun is the statements one run costs.
func (r *Report) TotalCallsPerRun() float64 {
	var n float64
	for _, st := range r.Statements {
		n += st.CallsPerRun
	}
	return n
}

// WriteFiles writes <label>.diag.txt, <label>.diag.json and one
// <label>.<profile>.pb.gz per profile into dir, and returns the paths.
func (r *Report) WriteFiles(dir, label string) ([]string, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create %s: %w", dir, err)
	}
	r.Label = label
	var written []string
	write := func(name string, data []byte) error {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			return fmt.Errorf("write %s: %w", path, err)
		}
		written = append(written, path)
		return nil
	}
	encoded, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode report: %w", err)
	}
	encoded = append(encoded, '\n')
	if err := write(label+".diag.json", encoded); err != nil {
		return written, err
	}
	if err := write(label+".diag.txt", []byte(r.Text())); err != nil {
		return written, err
	}
	//nolint:nilaway // Stop returns a nil report only with an error
	for _, p := range r.Profiles {
		if err := write(label+"."+p.Name+".pb.gz", p.Data); err != nil {
			return written, err
		}
	}
	return written, nil
}

// ReadReport loads a <label>.diag.json file.
func ReadReport(path string) (*Report, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var r Report
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	return &r, nil
}

// Text renders the report for a person.
func (r *Report) Text() string {
	var b strings.Builder
	title := r.Label
	if title == "" {
		title = r.Database
	}
	fmt.Fprintf(&b, "== %s: %.1f s window, %d runs\n", title, r.Window, r.Runs)
	for _, n := range r.Notes {
		fmt.Fprintf(&b, "note: %s\n", n)
	}

	w := r.Waits
	fmt.Fprintf(&b, "\n-- sessions: %d reads, %.1f client sessions on average\n", w.Ticks, w.AvgSessions)
	states := make([]string, 0, len(w.States))
	for s := range w.States {
		states = append(states, s)
	}
	sort.Strings(states)
	for _, s := range states {
		name := s
		if name == "" {
			name = "(no state)"
		}
		fmt.Fprintf(&b, "   %-34s %d\n", name, w.States[s])
	}

	b.WriteString("\n-- what the busy sessions waited on (share of non-idle readings)\n")
	tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	for _, row := range w.Waits {
		fmt.Fprintf(tw, "   %s\t%d\t%.1f%%\t\n", row.Key, row.Samples, 100*row.Share)
		for _, st := range row.Statements {
			fmt.Fprintf(tw, "      %s\t%d\t\t\n", st.Text, st.Count)
		}
	}
	_ = tw.Flush()

	if len(w.LockWaits) > 0 {
		b.WriteString("\n-- lock waits: waiting statement <-blocked by-> state and last statement of the holder\n")
		for _, c := range w.LockWaits {
			fmt.Fprintf(&b, "   %6d  %s\n", c.Count, c.Text)
		}
	}
	if len(w.IdleInTransaction) > 0 {
		b.WriteString("\n-- idle in transaction: last statement of the session\n")
		for _, c := range w.IdleInTransaction {
			fmt.Fprintf(&b, "   %6d  %s\n", c.Count, c.Text)
		}
	}

	if len(r.Statements) > 0 {
		fmt.Fprintf(&b, "\n-- statements per run by shape (%.1f in total)\n", r.TotalCallsPerRun())
		tw = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintf(tw, "   shape\tstatements\tcalls/run\tms/run\t\n")
		for _, row := range Shapes(r.Statements) {
			fmt.Fprintf(tw, "   %s\t%d\t%.2f\t%.2f\t\n", row.Shape, row.Statements, row.CallsPerRun, row.MsPerRun)
		}
		_ = tw.Flush()

		b.WriteString("\n-- statements by calls\n")
		tw = tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
		fmt.Fprintf(tw, "   calls/run\tms/run\tmean ms\tshape\tquery\t\n")
		for _, st := range r.Statements {
			fmt.Fprintf(tw, "   %.2f\t%.2f\t%.3f\t%s\t%s\t\n", st.CallsPerRun, st.MsPerRun, st.MeanMs, st.Shape, st.Query)
		}
		_ = tw.Flush()
	}

	for _, p := range r.Profiles {
		if p.Top == "" {
			continue
		}
		fmt.Fprintf(&b, "\n-- pprof %s\n%s\n", p.Name, p.Top)
	}
	return b.String()
}

// Compare lines two reports up by statement shape and by statement text, so two
// binaries whose SQL differs in column lists still line up. The first report is
// the base; Delta is second minus first.
func Compare(a, b *Report) string {
	var out strings.Builder
	nameA, nameB := labelOf(a, "A"), labelOf(b, "B")
	fmt.Fprintf(&out, "== %s (%d runs) against %s (%d runs)\n", nameA, a.Runs, nameB, b.Runs)
	fmt.Fprintf(&out, "statements per run: %.1f against %.1f (%+.1f)\n", a.TotalCallsPerRun(), b.TotalCallsPerRun(), b.TotalCallsPerRun()-a.TotalCallsPerRun())

	shapesA, shapesB := indexShapes(a), indexShapes(b)
	keys := unionKeys(shapesA, shapesB)
	sort.Slice(keys, func(i, j int) bool {
		di := shapesB[keys[i]].CallsPerRun - shapesA[keys[i]].CallsPerRun
		dj := shapesB[keys[j]].CallsPerRun - shapesA[keys[j]].CallsPerRun
		if di != dj {
			return di > dj
		}
		return keys[i] < keys[j]
	})
	out.WriteString("\n-- by shape, largest increase first\n")
	tw := tabwriter.NewWriter(&out, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "   shape\t%s calls/run\t%s calls/run\tdelta\t%s ms/run\t%s ms/run\t\n", nameA, nameB, nameA, nameB)
	for _, k := range keys {
		x, y := shapesA[k], shapesB[k]
		fmt.Fprintf(tw, "   %s\t%.2f\t%.2f\t%+.2f\t%.2f\t%.2f\t\n", k, x.CallsPerRun, y.CallsPerRun, y.CallsPerRun-x.CallsPerRun, x.MsPerRun, y.MsPerRun)
	}
	_ = tw.Flush()

	textsA, textsB := indexTexts(a), indexTexts(b)
	texts := unionKeysStatement(textsA, textsB)
	sort.Slice(texts, func(i, j int) bool {
		di := textsB[texts[i]].CallsPerRun - textsA[texts[i]].CallsPerRun
		dj := textsB[texts[j]].CallsPerRun - textsA[texts[j]].CallsPerRun
		if di != dj {
			return di > dj
		}
		return texts[i] < texts[j]
	})
	out.WriteString("\n-- by statement text, largest increase first\n")
	tw = tabwriter.NewWriter(&out, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "   %s/run\t%s/run\tdelta\tshape\tquery\t\n", nameA, nameB)
	for _, t := range texts {
		x, y := textsA[t], textsB[t]
		fmt.Fprintf(tw, "   %.2f\t%.2f\t%+.2f\t%s\t%s\t\n", x.CallsPerRun, y.CallsPerRun, y.CallsPerRun-x.CallsPerRun, shapeOf(x, y), t)
	}
	_ = tw.Flush()
	return out.String()
}

func labelOf(r *Report, fallback string) string {
	if r.Label != "" {
		return r.Label
	}
	return fallback
}

func shapeOf(x, y Statement) string {
	if x.Shape != "" {
		return x.Shape
	}
	return y.Shape
}

func indexShapes(r *Report) map[string]ShapeRow {
	out := map[string]ShapeRow{}
	for _, row := range Shapes(r.Statements) {
		out[row.Shape] = row
	}
	return out
}

func indexTexts(r *Report) map[string]Statement {
	out := make(map[string]Statement, len(r.Statements))
	for _, st := range r.Statements {
		out[st.Query] = st
	}
	return out
}

func unionKeys(a, b map[string]ShapeRow) []string {
	seen := map[string]struct{}{}
	var keys []string
	for k := range a {
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	for k := range b {
		if _, ok := seen[k]; !ok {
			keys = append(keys, k)
		}
	}
	return keys
}

func unionKeysStatement(a, b map[string]Statement) []string {
	seen := map[string]struct{}{}
	var keys []string
	for k := range a {
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	for k := range b {
		if _, ok := seen[k]; !ok {
			keys = append(keys, k)
		}
	}
	return keys
}
