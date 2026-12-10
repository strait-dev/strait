package migrationlint

import (
	"fmt"
	"io"
	"path/filepath"
	"strings"
)

// Exit codes returned by Run. CI reads them: a finding fails the job.
const (
	ExitClean    = 0
	ExitFindings = 1
	ExitError    = 2
)

// Run lints the migration folder dir and writes the findings to w, one block per finding:
// `file:line [rule] message` and the statement text, cut at 140 characters, on the next line.
// It reports findings only for migrations numbered above cutoff, because older migrations are
// history that was written before the rules. Orphaned up or down files, and findings marked
// AnyNumber, are reported at any number. The result is the process exit code: ExitClean when nothing is found, ExitFindings when
// anything is, and ExitError when the folder cannot be read.
func Run(w io.Writer, dir string, cutoff int) int {
	violations, err := LintDir(dir)
	if err != nil {
		_, _ = fmt.Fprintf(w, "migrationlint: %v\n", err)
		return ExitError
	}
	pairs, err := LintPairs(dir)
	if err != nil {
		_, _ = fmt.Fprintf(w, "migrationlint: %v\n", err)
		return ExitError
	}

	var findings []Violation
	for _, v := range violations {
		if num, ok := migrationNumber(v.File); ok && num <= cutoff && !v.AnyNumber {
			continue
		}
		findings = append(findings, v)
	}
	findings = append(findings, pairs...)

	for _, v := range findings {
		_, _ = fmt.Fprintln(w, v.String())
	}
	if len(findings) == 0 {
		return ExitClean
	}
	_, _ = fmt.Fprintf(w, "migrationlint: %d finding(s)\n", len(findings))
	return ExitFindings
}

// migrationNumber reads the leading digits of a migration file name such as
// 000191_something.up.sql.
func migrationNumber(file string) (int, bool) {
	base := filepath.Base(file)
	digits := base[:len(base)-len(strings.TrimLeft(base, "0123456789"))]
	if digits == "" {
		return 0, false
	}
	var n int
	for _, c := range digits {
		n = n*10 + int(c-'0')
	}
	return n, true
}
