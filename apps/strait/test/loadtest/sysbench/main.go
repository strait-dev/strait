// Command sysbench measures the whole engine, end to end, for one or more
// Strait binaries: the same scenarios against the same Postgres and Redis,
// alternating binaries, on one machine.
//
// Each run starts a fresh database and a fresh server, drives the scenario
// through the HTTP API, serves the customer endpoint itself, and reads the
// resource counters from Postgres and /proc. Results are JSON files; the
// -report flag renders them as tables and lists where a binary is worse than
// the baseline.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"strait/test/loadtest/diag"
)

type binaryFlag []string

func (b *binaryFlag) String() string { return strings.Join(*b, ",") }

func (b *binaryFlag) Set(v string) error {
	if !strings.Contains(v, "=") {
		return errors.New("use label=path")
	}
	*b = append(*b, v)
	return nil
}

func main() {
	var bins binaryFlag
	flag.Var(&bins, "bin", "binary to measure as label=path, repeatable; the report compares against the label master, or the first label alphabetically")
	only := flag.String("scenarios", "all", "comma separated scenario names, or all")
	rounds := flag.Int("rounds", 1, "rounds; binaries alternate order from one round to the next")
	out := flag.String("out", "sysbench-results", "directory for the JSON results")
	durScale := flag.Float64("scale-duration", 1, "multiplier on scenario durations")
	rateScale := flag.Float64("scale-rate", 1, "multiplier on offered rates")
	sizeScale := flag.Float64("scale-size", 1, "multiplier on counts such as 10,000 schedules")
	reportOnly := flag.Bool("report", false, "only render the results directory as markdown")
	list := flag.Bool("list", false, "list the scenarios")
	overrides := envFlag{}
	flag.Var(overrides, "env", "server setting as KEY=VALUE for every run, repeatable; wins over the scenario's own, such as DB_MAX_CONNS=100")
	capacity := flag.Bool("capacity", false, "run the capacity matrix: each area as a step load on every binary")
	areasFlag := flag.String("areas", "all", "capacity areas, comma separated, or all")
	configs := flag.String("configs", "default,pool200", "capacity configurations: default, and pool200 for the areas that have a tuned row")
	capReport := flag.String("capacity-report", "", "render the capacity cells of -out into this directory as capacity.md and capacity.json")
	singleRound := flag.String("single-round-areas", "", "capacity areas measured in one round whatever -rounds says, comma separated")
	resume := flag.Bool("resume", false, "capacity run: skip the cells whose result file already exists")
	memoryGB := flag.Int("memory-gb", 8, "memory of the box, written into the capacity report")
	var commits binaryFlag
	flag.Var(&commits, "commit", "label=commit of a binary, written into the capacity report, repeatable")
	flag.Parse()

	if *list {
		for _, s := range allScenarios() {
			fmt.Printf("%-12s %s\n", s.Name, s.Title)
		}
		areas := allAreas()
		for i := range areas {
			fmt.Printf("%-16s capacity: %s\n", areas[i].Name, areas[i].Title)
		}
		return
	}
	if *capReport != "" {
		if err := renderCapacity(*out, *capReport, parseBinaries(commits), *memoryGB); err != nil {
			log.Fatal(err)
		}
		return
	}
	if *reportOnly {
		if err := renderReport(*out, os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(bins) == 0 {
		log.Fatal("give at least one -bin label=path")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	sc := scale{Duration: *durScale, Rate: *rateScale, Size: *sizeScale, Env: overrides}
	if *capacity {
		if err := runCapacity(ctx, bins, *areasFlag, *configs, *out, sc, capacityPlan{Rounds: *rounds, Single: parseSet(*singleRound), Resume: *resume}); err != nil {
			log.Fatal(err) //nolint:gocritic // the process is exiting; nothing is left for stop to release
		}
		return
	}
	if err := runAll(ctx, bins, *only, *rounds, *out, sc); err != nil {
		log.Fatal(err)
	}
}

func selectScenarios(only string) ([]scenario, error) {
	all := allScenarios()
	if only == "all" {
		return all, nil
	}
	var picked []scenario
	for name := range strings.SplitSeq(only, ",") {
		found := false
		for _, s := range all {
			if s.Name == strings.TrimSpace(name) {
				picked = append(picked, s)
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("unknown scenario %q", name)
		}
	}
	return picked, nil
}

// envFlag collects KEY=VALUE server settings.
type envFlag map[string]string

func (e envFlag) String() string { return fmt.Sprint(map[string]string(e)) }

func (e envFlag) Set(v string) error {
	key, value, ok := strings.Cut(v, "=")
	if !ok || key == "" {
		return errors.New("use KEY=VALUE")
	}
	e[key] = value
	return nil
}

type namedBinary struct{ Label, Path string }

func parseBinaries(bins []string) []namedBinary {
	out := make([]namedBinary, 0, len(bins))
	for _, b := range bins {
		label, path, _ := strings.Cut(b, "=")
		out = append(out, namedBinary{Label: label, Path: path})
	}
	return out
}

// order rotates the binaries so that no binary always runs first or last.
func order(bins []namedBinary, round, scenarioIdx int) []namedBinary {
	n := len(bins)
	out := make([]namedBinary, 0, n)
	shift := (round + scenarioIdx) % n
	for i := range n {
		out = append(out, bins[(i+shift)%n])
	}
	return out
}

func runAll(ctx context.Context, rawBins []string, only string, rounds int, outDir string, sc scale) error {
	scenarios, err := selectScenarios(only)
	if err != nil {
		return err
	}
	bins := parseBinaries(rawBins)
	if err := os.MkdirAll(outDir, 0o750); err != nil {
		return fmt.Errorf("create %s: %w", outDir, err)
	}
	logDir := filepath.Join(outDir, "logs")
	if err := os.MkdirAll(logDir, 0o750); err != nil {
		return fmt.Errorf("create %s: %w", logDir, err)
	}
	in, err := startInfra(ctx)
	if err != nil {
		return err
	}
	defer in.close(context.WithoutCancel(ctx))

	for round := 1; round <= rounds; round++ {
		for idx, s := range scenarios {
			for _, bin := range order(bins, round, idx) {
				if ctx.Err() != nil {
					return fmt.Errorf("interrupted: %w", ctx.Err())
				}
				log.Printf("round %d: %s on %s", round, s.Name, bin.Label)
				res, err := runOne(ctx, in, s, bin, round, logDir, sc)
				if err != nil {
					log.Printf("round %d: %s on %s failed: %v", round, s.Name, bin.Label, err)
					res.notef("failed: %v", err)
				}
				if err := writeResult(outDir, res); err != nil {
					return err
				}
				log.Printf("round %d: %s on %s done: %s", round, s.Name, bin.Label, oneLine(res))
			}
		}
	}
	return nil
}

func oneLine(r *result) string {
	return fmt.Sprintf("accepted %d at %.0f/s, completed %d, %.0f/s, start p99 %.0f ms",
		r.Accepted, r.TriggersPerSec, r.RunsCompleted, r.CompletedPerSec, r.Latencies["trigger_to_start"].P99)
}

func writeResult(dir string, r *result) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal result: %w", err)
	}
	data = append(data, '\n')
	name := fmt.Sprintf("%s__%s__r%d.json", r.Scenario, r.Binary, r.Round)
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

// runOne runs one scenario on one binary, on a fresh database. A failed run
// still returns its partial result.
func runOne(ctx context.Context, in *infra, s scenario, bin namedBinary, round int, logDir string, sc scale) (*result, error) {
	res := &result{Scenario: s.Name, Binary: bin.Label, Round: round, VCPU: vcpu()}
	database := fmt.Sprintf("bench_%s_%s_r%d", strings.ReplaceAll(s.Name, "-", "_"), bin.Label, round)
	if err := in.freshDatabase(ctx, database); err != nil {
		return res, err
	}
	ep, err := startEndpoint(s.Name == "c-chain" || s.Name == "c-fanout")
	if err != nil {
		return res, err
	}
	e := &env{infra: in, endpoint: ep, database: database, scale: sc, rate: s.Rate}
	e.diagEnv, e.diagOn = diag.FromEnv()
	e.diagLabel = fmt.Sprintf("%s__%s__r%d", s.Name, bin.Label, round)
	defer e.stop(context.WithoutCancel(ctx))
	sequin, err := startFakeSequin()
	if err != nil {
		return res, err
	}
	defer sequin.close()
	srv, err := startServer(ctx, bin.Path, bin.Label, database, logDir, mergeSettings(sequin.settings(), s.Env, e.diagEnv.ServerSettings(), sc.Env))
	if err != nil {
		return res, err
	}
	e.server = srv
	e.client = newClient(srv.URL, 512)
	runCtx, cancel := context.WithTimeout(ctx, 45*time.Minute)
	defer cancel()
	if err := s.Run(runCtx, e, res); err != nil {
		return res, fmt.Errorf("%s: %w", s.Name, err)
	}
	return res, nil
}

// mergeSettings returns the union of the maps, the later one winning.
func mergeSettings(sets ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range sets {
		maps.Copy(out, m)
	}
	return out
}
