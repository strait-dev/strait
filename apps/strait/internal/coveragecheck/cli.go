package coveragecheck

import (
	"flag"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"time"
)

// defaultShown is how many problems the command prints unless -max says
// otherwise.
const defaultShown = 20

// Run is the coveragecheck command. It returns the process exit code: 0 when
// every check passes, 1 when any check fails, and 2 for a bad command line.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // flag handling and report printing of one command
func Run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("coveragecheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var opts Options
	var skip string
	var redact bool
	maxShown := defaultShown
	fs.StringVar(&opts.CoverageDir, "coverage", "", "directory with the coverage matrices (required)")
	fs.StringVar(&opts.SrcDir, "src", "", "Go module root that Test column paths are relative to, apps/strait (required)")
	fs.StringVar(&opts.QuestionsFile, "questions", "", "open-questions.md (default: ../v2/open-questions.md next to the coverage directory)")
	fs.StringVar(&opts.CodeownersFile, "codeowners", "", "CODEOWNERS file of the plan repo (default: found next to the coverage directory)")
	fs.StringVar(&skip, "skip", "", "comma-separated rule names to ignore: "+strings.Join(Rules, ", "))
	fs.StringVar(&opts.PhaseEnd, "phase-end", "", "phase that is closing: also fail on its missing and partial rows, and on those of earlier phases")
	fs.IntVar(&maxShown, "max", defaultShown, "number of problems to print (0 prints all; -phase-end prints all unless -max is set)")
	fs.BoolVar(&redact, "redact", false, "print the rule, row ID and place of each problem only, for a log that must not quote the private plan")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if opts.PhaseEnd != "" {
		if !slices.Contains(phaseOrder, opts.PhaseEnd) {
			fmt.Fprintf(stderr, "coveragecheck: unknown phase %q in -phase-end\n", opts.PhaseEnd)
			return 2
		}
		// The gate's output is the list of work left, so it is not cut short.
		maxSet := false
		fs.Visit(func(f *flag.Flag) { maxSet = maxSet || f.Name == "max" })
		if !maxSet {
			maxShown = 0
		}
	}
	if opts.CoverageDir == "" || opts.SrcDir == "" {
		fmt.Fprintln(stderr, "usage: coveragecheck -coverage <dir> -src <apps/strait> [-questions file] [-codeowners file] [-skip rules] [-phase-end phase] [-redact]")
		return 2
	}
	if skip != "" {
		opts.Skip = strings.Split(skip, ",")
		for _, s := range opts.Skip {
			if !knownRule(s) {
				fmt.Fprintf(stderr, "coveragecheck: unknown rule %q in -skip\n", s)
				return 2
			}
		}
	}

	start := time.Now()
	res := Check(opts)
	elapsed := time.Since(start).Round(time.Millisecond)

	if len(res.Problems) == 0 {
		fmt.Fprintf(stdout, "coveragecheck: ok, %d matrices, %d rows, %s\n", res.Matrices, res.Rows, elapsed)
		return 0
	}
	shown := res.Problems
	if maxShown > 0 && len(shown) > maxShown {
		shown = shown[:maxShown]
	}
	for _, p := range shown {
		if redact {
			fmt.Fprintln(stdout, p.redacted())
			continue
		}
		fmt.Fprintln(stdout, p)
	}
	if hidden := len(res.Problems) - len(shown); hidden > 0 {
		fmt.Fprintf(stdout, "... and %d more problems not shown\n", hidden)
	}
	fmt.Fprintf(stdout, "problems by rule: %s\n", byRule(res.Problems))
	fmt.Fprintf(stdout, "coveragecheck: FAIL, %d problems in %d matrices (%d rows), %s\n", len(res.Problems), res.Matrices, res.Rows, elapsed)
	return 1
}

func knownRule(name string) bool {
	return slices.Contains(Rules, name)
}

func byRule(problems []Problem) string {
	counts := map[string]int{}
	for _, p := range problems {
		counts[p.Rule]++
	}
	rules := make([]string, 0, len(counts))
	for r := range counts {
		rules = append(rules, r)
	}
	sort.Slice(rules, func(i, j int) bool {
		if counts[rules[i]] != counts[rules[j]] {
			return counts[rules[i]] > counts[rules[j]]
		}
		return rules[i] < rules[j]
	})
	parts := make([]string, len(rules))
	for i, r := range rules {
		parts[i] = fmt.Sprintf("%s %d", r, counts[r])
	}
	return strings.Join(parts, ", ")
}
