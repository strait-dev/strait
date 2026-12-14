// Command ciplan decides what a CI run does and whether it passed.
//
// Usage:
//
//	ciplan plan -event pull_request -payload event.json [-changed files.txt] [-integration shards.json] [-integration-race shards.json]
//	        [-crash-shards file] [-merge-tree TREE -head-tree TREE]
//	ciplan integration-packages
//	ciplan guards [-repository]
//	ciplan gate -plan "$PLAN" -needs "$NEEDS"
//	ciplan release-head -pulls pulls.json -sha SHA -repo owner/name
//	ciplan release-gate -runs runs.json -checks checks.json -ref BRANCH -repo owner/name -tagged tagged.json -head head.json
//
// plan, guards, gate and the release checks serve .github/workflows; see
// docs/contributing/ci.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const usage = "usage: ciplan plan|integration-packages|guards|gate|release-head|release-gate [flags]"

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "ciplan:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	switch args[0] {
	case "plan":
		return planCommand(ctx, flags, args[1:], stdout)
	case "integration-packages":
		return integrationCommand(ctx, flags, args[1:], stdout)
	case "guards":
		return guardsCommand(ctx, flags, args[1:], stdout)
	case "gate":
		return gateCommand(flags, args[1:], stdout)
	case "release-head":
		return releaseHeadCommand(flags, args[1:], stdout)
	case "release-gate":
		return releaseGateCommand(flags, args[1:], stdout)
	default:
		return errors.New(usage)
	}
}

// Plan is the output of the plan job, which every later job of ci.yml reads.
type Plan struct {
	// Blocked says why the gate fails whatever the jobs do.
	Blocked string          `json:"blocked,omitempty"`
	Run     map[string]bool `json:"run"`
	// Checks is which parts of the static job run.
	Checks map[string]bool `json:"checks"`
	Crash  Crash           `json:"crash"`
	Load   Load            `json:"load"`
	// Changed is the packages the go-changed job tests, space separated.
	Changed string `json:"changed"`
	// Integration and IntegrationRace are the shards testtimings planned.
	Integration     json.RawMessage `json:"integration"`
	IntegrationRace json.RawMessage `json:"integration_race"`
	Fuzz            []FuzzShard     `json:"fuzz"`
}

//nolint:cyclop,gocognit,gocyclo,maintidx // flag checks and input reads of one command, in order
func planCommand(ctx context.Context, flags *flag.FlagSet, args []string, stdout io.Writer) error {
	dir := flags.String("dir", ".", "Go module directory")
	event := flags.String("event", "", "event name")
	payload := flags.String("payload", "", "event payload file")
	changed := flags.String("changed", "", "file of git diff -z --name-only output; without it every fast check runs")
	integration := flags.String("integration", "", "integration shards from testtimings plan")
	race := flags.String("integration-race", "", "integration race shards from testtimings plan")
	crash := flags.String("crash-shards", "", "crash shard list; by default the one of the repository")
	mergeTree := flags.String("merge-tree", "", "tree of the merge commit a pull request run checks out")
	headTree := flags.String("head-tree", "", "tree of the pull request head, the second parent of that commit")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *event == "" || *payload == "" {
		return errors.New("plan needs -event and -payload")
	}

	var e Event
	if err := readJSON(*payload, &e); err != nil {
		return err
	}
	e.Name = *event
	var files []string
	if *changed != "" {
		data, err := os.ReadFile(*changed) //nolint:gosec // the operator names the file to read
		if err != nil {
			return fmt.Errorf("read the changed files: %w", err)
		}
		files = changedFiles(data)
	}

	g, err := loadGraph(ctx, *dir)
	if err != nil {
		return err
	}
	targets, err := fuzzTargets(*dir)
	if err != nil {
		return err
	}
	var affected []string
	if *changed != "" {
		affected = g.affected(files)
	}
	selected := choose(e, files, *changed != "", len(affected) > 0)
	if err := selected.upToDate(e, *mergeTree, *headTree); err != nil {
		return err
	}

	if e.Name == eventPullRequest {
		models, err := readModelNames(*dir)
		if err != nil {
			return err
		}
		named, err := models.changedBy(*dir, files)
		if err != nil {
			return err
		}
		selected.addModels(named)
	}

	plan := Plan{
		Blocked: selected.Blocked,
		Run:     selected.Run,
		Checks:  selected.Checks,
		Crash:   selected.Crash,
		Load:    selected.Load,
		Changed: strings.Join(affected, " "),
		Fuzz:    fuzzShards(targets),
	}
	if *crash == "" {
		*crash = filepath.Join(*dir, "..", "..", ".github", "crash-shards.json")
	}
	if plan.Crash.Jobs, err = crashJobs(*crash, plan.Crash.Nightly); err != nil {
		return err
	}
	for _, shards := range []struct {
		file string
		into *json.RawMessage
	}{{*integration, &plan.Integration}, {*race, &plan.IntegrationRace}} {
		if shards.file == "" {
			*shards.into = json.RawMessage("[]")
			continue
		}
		if err := readJSON(shards.file, shards.into); err != nil {
			return err
		}
	}
	if err := plan.withinBudget(); err != nil {
		return err
	}
	return writeJSON(stdout, plan)
}

// changedFiles reads what git diff -z --name-only writes: each path as it is,
// ended by a NUL.
func changedFiles(data []byte) []string {
	return strings.FieldsFunc(string(data), func(r rune) bool { return r == 0 })
}

func integrationCommand(ctx context.Context, flags *flag.FlagSet, args []string, stdout io.Writer) error {
	dir := flags.String("dir", ".", "Go module directory")
	if err := flags.Parse(args); err != nil {
		return err
	}
	plain, err := goList(ctx, *dir, "")
	if err != nil {
		return err
	}
	integration, err := goList(ctx, *dir, integrationSuite)
	if err != nil {
		return err
	}
	for _, name := range integrationPackages(plain, integration) {
		fmt.Fprintln(stdout, name)
	}
	return nil
}

func gateCommand(flags *flag.FlagSet, args []string, stdout io.Writer) error {
	planJSON := flags.String("plan", "", "the plan output of the plan job")
	needsJSON := flags.String("needs", "", "toJSON(needs) of the gate job")
	if err := flags.Parse(args); err != nil {
		return err
	}
	var needs map[string]need
	if err := json.Unmarshal([]byte(*needsJSON), &needs); err != nil {
		return fmt.Errorf("decode needs: %w", err)
	}
	var plan Plan
	// A plan job that failed wrote no plan; verdict reports the job.
	if *planJSON != "" {
		if err := json.Unmarshal([]byte(*planJSON), &plan); err != nil {
			return fmt.Errorf("decode plan: %w", err)
		}
	}
	return verdict(stdout, plan, needs)
}

func releaseHeadCommand(flags *flag.FlagSet, args []string, stdout io.Writer) error {
	pullsFile := flags.String("pulls", "", "pull requests of the tagged commit, as the REST API lists them")
	sha := flags.String("sha", "", "tagged commit")
	repo := flags.String("repo", "", "owner/name")
	if err := flags.Parse(args); err != nil {
		return err
	}
	var pulls []pull
	if err := readJSON(*pullsFile, &pulls); err != nil {
		return err
	}
	headSHA, headRef, err := releaseHead(pulls, *sha, *repo)
	if err != nil {
		return err
	}
	fmt.Fprintln(stdout, headSHA, headRef)
	return nil
}

func releaseGateCommand(flags *flag.FlagSet, args []string, stdout io.Writer) error {
	runsFile := flags.String("runs", "", "ci.yml runs of the release head, as the REST API lists them")
	checksFile := flags.String("checks", "", "check runs of the release head, as the REST API lists them")
	ref := flags.String("ref", "", "release branch")
	repo := flags.String("repo", "", "owner/name")
	taggedFile := flags.String("tagged", "", "the tagged commit, as the REST API answers it")
	headFile := flags.String("head", "", "the release head commit, as the REST API answers it")
	if err := flags.Parse(args); err != nil {
		return err
	}
	var runs workflowRuns
	if err := readJSON(*runsFile, &runs); err != nil {
		return err
	}
	var checks checkRuns
	if err := readJSON(*checksFile, &checks); err != nil {
		return err
	}
	if err := releaseVerdict(runs, checks, *ref, *repo); err != nil {
		return err
	}
	var tagged, head commit
	if err := readJSON(*taggedFile, &tagged); err != nil {
		return err
	}
	if err := readJSON(*headFile, &head); err != nil {
		return err
	}
	if err := releaseTree(tagged, head); err != nil {
		return err
	}
	fmt.Fprintln(stdout, "the release pull request passed ci-gate and the tag holds what it tested")
	return nil
}

func readJSON(path string, into any) error {
	data, err := os.ReadFile(path) //nolint:gosec // the operator names the file to read
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if err := json.Unmarshal(data, into); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

// writeJSON writes one line, which a workflow step output holds whole.
func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	return nil
}
