// Command testtimings keeps the test timing report and plans test shards from
// it.
//
// Usage:
//
//	testtimings record -suite integration -out ../../.github/test-timings.json run.jsonl...
//	testtimings plan -suite integration -timings ../../.github/test-timings.json -shards 3 -parallel 2 [package...]
//
// record reads the output of go test -json and writes the wall clock of every
// package and top-level test. plan prints the shards a CI matrix runs, packing
// the packages into a fixed number of them.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
)

const usage = "usage: testtimings record|plan [flags] [args]"

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "testtimings:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "record":
		return record(args[1:])
	case "plan":
		return plan(args[1:], stdout)
	default:
		return errors.New(usage)
	}
}

func record(args []string) error {
	flags := flag.NewFlagSet("record", flag.ContinueOnError)
	suite := flags.String("suite", "", "suite name, such as unit or integration")
	out := flags.String("out", "", "timing report to write")
	cpus := flags.Int("cpus", runtime.NumCPU(), "cores of the machine that ran the tests")
	merge := flags.Bool("merge", false, "keep the packages of the suite that the inputs do not name")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *suite == "" || *out == "" || flags.NArg() == 0 {
		return errors.New("record needs -suite, -out and at least one go test -json file")
	}

	packages := make(map[string]Package)
	for _, path := range flags.Args() {
		if err := readFile(path, packages); err != nil {
			return err
		}
	}

	report, err := loadReport(*out)
	if errors.Is(err, os.ErrNotExist) {
		report, err = Report{}, nil
	}
	if err != nil {
		return err
	}
	report.Set(*suite, *cpus, packages, *merge)

	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	// #nosec G306 -- the report is a checked-in repository file
	if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil { //nolint:gosec // the report is a checked-in repository file
		return fmt.Errorf("write report: %w", err)
	}
	return nil
}

func readFile(path string, packages map[string]Package) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open test output: %w", err)
	}
	defer f.Close()
	if err := ReadEvents(f, packages); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func loadReport(path string) (Report, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Report{}, fmt.Errorf("read report: %w", err)
	}
	var report Report
	if err := json.Unmarshal(data, &report); err != nil {
		return Report{}, fmt.Errorf("decode report %s: %w", path, err)
	}
	return report, nil
}

func plan(args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("plan", flag.ContinueOnError)
	suite := flags.String("suite", "", "suite to plan")
	timings := flags.String("timings", "", "timing report to read")
	shards := flags.Int("shards", 1, "most shards to plan")
	parallel := flags.Int("parallel", 1, "packages a shard tests at once, as go test -p")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *suite == "" || *timings == "" {
		return errors.New("plan needs -suite and -timings")
	}
	if *shards < 1 || *parallel < 1 {
		return errors.New("plan needs -shards and -parallel of at least 1")
	}
	report, err := loadReport(*timings)
	if err != nil {
		return err
	}
	recorded, ok := report.Suites[*suite]
	if !ok {
		return fmt.Errorf("the report has no suite %q", *suite)
	}
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(Plan(recorded.Packages, flags.Args(), *shards, *parallel)); err != nil {
		return fmt.Errorf("encode plan: %w", err)
	}
	return nil
}
