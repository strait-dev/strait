package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"strait/test/loadtest/diag"
)

// The capacity matrix runs each area of the engine on every binary as a step
// load: the offered load rises one step at a time on one server until a step
// breaks the objective, and the last step that held is the area's maximum
// sustainable load. A cell is one area on one binary at one configuration, on a
// fresh database.

const (
	// sloStartP99 is the p99 trigger to start a step must stay under.
	sloStartP99 = time.Second
	// sloMaxShed is the share of 429 answers a step may carry.
	sloMaxShed = 0.01
	// defaultBurstBudget is how long a burst may take to finish when the area
	// does not name its own.
	defaultBurstBudget = 30 * time.Second
	// stepHold is how long a rate step offers its load.
	stepHold = 12 * time.Second
	// stepDrain bounds the wait for a step's runs to start and finish.
	stepDrain = 25 * time.Second
	// cellTimeout bounds one cell, before a longer -scale-duration stretches it.
	cellTimeout = 10 * time.Minute
)

// loadKind says what holding the objective means for an area.
type loadKind string

const (
	// kindRate offers a steady load; a step holds when its p99 start stays under
	// the objective and everything it accepted finishes.
	kindRate loadKind = "rate"
	// kindBurst offers a batch at once; a step holds when the whole batch
	// finishes within the area's budget.
	kindBurst loadKind = "burst"
)

// area is one row of the capacity report.
type area struct {
	Name  string
	Title string
	// Unit names what Load counts, per second for a rate area.
	Unit  string
	Kind  loadKind
	Steps []float64
	// Hold overrides stepHold.
	Hold time.Duration
	// Budget is how long a burst may take; zero means defaultBurstBudget.
	Budget time.Duration
	// Tuned also runs the area with DB_MAX_CONNS=200.
	Tuned bool
	// Always is a load that runs even after a smaller one broke, for an area with
	// a load the report must carry. Zero means none.
	Always float64
	// Timeout overrides cellTimeout.
	Timeout time.Duration
	// Warmup offers the first step's load once, unrecorded, before the steps.
	Warmup bool
	// Env is extra server settings.
	Env map[string]string
	// KeepBodies makes the endpoint keep request bodies, which workflow areas read.
	KeepBodies bool
	// Needs returns why the binary cannot run the area, or "".
	Needs func(label string) string
	// Setup builds the area on a fresh server and returns its step function.
	Setup func(ctx context.Context, c *cell) (stepFunc, error)
}

// timeout bounds a cell of the area: longer steps get a longer cell.
func (a *area) timeout(sc scale) time.Duration {
	limit := a.Timeout
	if limit == 0 {
		limit = cellTimeout
	}
	return time.Duration(float64(limit) * max(sc.Duration, 1))
}

// runsNext reports whether a load runs after the steps before it: a step that broke ends the ladder,
// but for the load the report must carry.
func (a *area) runsNext(before []stepOut, load float64) bool {
	return len(before) == 0 || before[len(before)-1].Held || load == a.Always
}

// stepFunc offers one step of load and returns what it measured.
type stepFunc func(ctx context.Context, load float64, hold time.Duration) (stepOut, error)

// cost is the database and CPU cost of one unit of work.
type cost struct {
	Units          int     `json:"units"`
	Statements     float64 `json:"statements"`
	Commits        float64 `json:"commits"`
	WALBytes       float64 `json:"wal_bytes"`
	PostgresCPUMs  float64 `json:"postgres_cpu_ms"`
	ServerCPUMs    float64 `json:"server_cpu_ms"`
	PostgresCPUPct float64 `json:"postgres_cpu_pct_of_one_core"`
	ServerCPUPct   float64 `json:"server_cpu_pct_of_one_core"`
	PeakConns      int     `json:"peak_connections"`
	// BoxBusyPct is the share of the CPU of the server's machine that was used, by anything on it, and
	// BoxStolenPct the share its host gave to other virtual machines. ServerCPUPctOf is ServerCPUPct by
	// the mode of the process.
	BoxBusyPct     float64            `json:"box_busy_pct,omitempty"`
	BoxStolenPct   float64            `json:"box_stolen_pct,omitempty"`
	ServerCPUPctOf map[string]float64 `json:"server_cpu_pct_of_one_core_by_mode,omitempty"`
}

// stepOut is one step of a cell.
type stepOut struct {
	Load float64 `json:"load"`
	Held bool    `json:"held"`
	// Why names the objective a broken step missed.
	Why       string         `json:"why,omitempty"`
	Offered   int            `json:"offered"`
	Accepted  int            `json:"accepted"`
	Codes     map[string]int `json:"codes,omitempty"`
	ErrorRate float64        `json:"error_rate"`
	ShedRate  float64        `json:"shed_rate"`
	// Latencies holds the area's named samples; "start" is the one the objective
	// reads, "handoff" is a step's wait behind the one it depends on.
	Latencies  map[string]latency `json:"latencies,omitempty"`
	Units      int                `json:"units"`
	Completed  int                `json:"completed"`
	Unfinished int                `json:"unfinished"`
	// UnitsPerSec is completed runs per second from the first offer to the last
	// completion.
	UnitsPerSec  float64            `json:"units_per_sec"`
	DrainSecs    float64            `json:"drain_secs"`
	Values       map[string]float64 `json:"values,omitempty"`
	Cost         cost               `json:"cost"`
	OpenCircuits int                `json:"open_circuits"`
	Notes        []string           `json:"notes,omitempty"`
	// Health is the tables and the queue over the step. It is judged only on a step that held: a
	// server offered more than it can do falls behind, which is what the step measures.
	Health *healthReport `json:"health,omitempty"`
}

func (s *stepOut) lat(name string, sample []time.Duration) {
	if s.Latencies == nil {
		s.Latencies = map[string]latency{}
	}
	s.Latencies[name] = summarize(sample)
}

func (s *stepOut) val(name string, v float64) {
	if s.Values == nil {
		s.Values = map[string]float64{}
	}
	s.Values[name] = v
}

func (s *stepOut) notef(format string, args ...any) {
	s.Notes = append(s.Notes, fmt.Sprintf(format, args...))
}

// applyCodes fills the error and shed rates from the answer codes of the offers.
func (s *stepOut) applyCodes(codes map[string]int, requests int) {
	s.Codes = codes
	s.Offered = requests
	ok := codes["200"] + codes["201"] + codes["202"] + codes["204"]
	s.ShedRate = ratio(codes["429"], requests)
	s.ErrorRate = ratio(requests-ok-codes["429"], requests)
}

// judge decides whether the step held the objective of its area.
func (s *stepOut) judge(a area) {
	var why []string
	if s.ErrorRate > 0 {
		why = append(why, fmt.Sprintf("errors %.2f%%", s.ErrorRate*100))
	}
	if s.ShedRate > sloMaxShed {
		why = append(why, fmt.Sprintf("shed %.1f%%", s.ShedRate*100))
	}
	if s.Unfinished > 0 {
		why = append(why, fmt.Sprintf("%d of %d units unfinished", s.Unfinished, s.Units))
	}
	objective := func(name string) {
		if p99 := s.Latencies[name].P99; p99 > millis(sloStartP99) {
			why = append(why, fmt.Sprintf("%s p99 %.0f ms", name, p99))
		}
	}
	switch a.Kind {
	case kindRate:
		for _, name := range []string{"start", "handoff", "delivery", "read"} {
			objective(name)
		}
	case kindBurst:
		objective("stream")
		budget := a.Budget
		if budget == 0 {
			budget = defaultBurstBudget
		}
		if s.DrainSecs > budget.Seconds() {
			why = append(why, fmt.Sprintf("took %.0f s of a %.0f s budget", s.DrainSecs, budget.Seconds()))
		}
	}
	s.Held = len(why) == 0
	s.Why = strings.Join(why, "; ")
}

// maxStolenPct is the share of the CPU a host may take from a step that breaks. Above it the step says
// what the host had left and not what the server can do. A step that held anyway still counts.
const maxStolenPct = 5

// robbed reports whether the step broke while the host took CPU from the machine of the server.
func (s *stepOut) robbed() bool { return !s.Held && s.Cost.BoxStolenPct > maxStolenPct }

// judgeHealth judges the queue health of a step that held. A burst is a backlog on
// purpose, whose runs wait by design: its objective is the time the whole batch
// takes, so the wait for a claim is recorded and not judged.
func (s *stepOut) judgeHealth(a area, limits healthLimits) {
	if a.Kind == kindBurst {
		limits = maps.Clone(limits)
		delete(limits, healthWaitMetric)
	}
	switch {
	case s.Health == nil:
	case s.Held:
		s.Health.judge(limits)
	default:
		s.Health.Verdict = healthNotHeld
	}
}

// cellResult is one area on one binary at one configuration.
type cellResult struct {
	Area   string `json:"area"`
	Title  string `json:"title"`
	Unit   string `json:"unit"`
	Kind   string `json:"kind"`
	Binary string `json:"binary"`
	Config string `json:"config"`
	// Round numbers the repeat of this cell: every round is a fresh database and server.
	Round int `json:"round"`
	// VCPU is the CPUs of the machine the server ran on, and GeneratorApart says the load came from
	// another one.
	VCPU           int  `json:"vcpu"`
	GeneratorApart bool `json:"generator_apart,omitempty"`
	// Topology is the processes the server was made of, such as api=1,engine=3,gateway=1.
	Topology string `json:"topology,omitempty"`
	// StatementTrack is what pg_stat_statements counted: "top" is the statements a client
	// sent, "all" also the statements functions run.
	StatementTrack string    `json:"statement_track,omitempty"`
	Skipped        string    `json:"skipped,omitempty"`
	Invalid        string    `json:"invalid,omitempty"`
	Failed         string    `json:"failed,omitempty"`
	Steps          []stepOut `json:"steps,omitempty"`
	// MaxLoad is the load of the last step that held, zero when none did.
	MaxLoad float64 `json:"max_load"`
	// MaxUnitsPerSec is the completed runs per second of that step.
	MaxUnitsPerSec float64 `json:"max_units_per_sec"`
	// Common is the first step, the load every binary is read at.
	Common   *stepOut `json:"common,omitempty"`
	WallSecs float64  `json:"wall_secs"`
	// Values are figures of the cell's setup, such as how long the streams took
	// to connect.
	Values map[string]float64 `json:"values,omitempty"`
}

// healthFailures are the held steps of the cell that broke a health limit.
func (cr *cellResult) healthFailures() []healthFailure {
	var out []healthFailure
	for i := range cr.Steps {
		if h := cr.Steps[i].Health; h != nil && h.Verdict == healthFail {
			out = append(out, healthFailure{
				Binary: cr.Binary, Why: h.Failures,
				Load: fmt.Sprintf("%s (%s, round %d) at %s %s", cr.Area, cr.Config, max(cr.Round, 1), fnum(cr.Steps[i].Load), cr.Unit),
			})
		}
	}
	return out
}

// cell is what an area's setup runs in.
type cell struct {
	e      *env
	bin    namedBinary
	config string
	// scratch holds the fresh counters of the window a step measures.
	circuits func(ctx context.Context) (int, error)
	// cleanup runs, last first, when the cell ends.
	cleanup []func()
	// values are figures of the setup the report carries with the cell.
	values map[string]float64
	// health is what the window of the last step read.
	health *healthReport
}

// window measures the resource cost of what a step runs between its start and
// the returned end function. units is how many runs the window created.
func (c *cell) window(ctx context.Context) (end func(units int) cost, err error) {
	if err := c.e.begin(ctx); err != nil {
		return nil, err
	}
	return func(units int) cost {
		res := &result{}
		if err := c.e.end(ctx, res, units); err != nil {
			log.Printf("capacity: close the cost window: %v", err)
		}
		c.health = res.Health
		byMode := map[string]float64{}
		for _, p := range c.e.server.procs {
			byMode[p.role] = res.Values[serverCPUValue+p.role]
		}
		return cost{
			BoxBusyPct:     res.Values[boxBusyValue],
			BoxStolenPct:   res.Values[boxStolenValue],
			ServerCPUPctOf: byMode,
			Units:          units,
			Statements:     res.StatementsPerRun,
			Commits:        res.CommitsPerRun,
			WALBytes:       res.WALBytesPerRun,
			PostgresCPUMs:  res.PostgresCPUPerRun,
			ServerCPUMs:    res.ServerCPUPerRun,
			PostgresCPUPct: res.PostgresCPUPct,
			ServerCPUPct:   res.ServerCPUPct,
			PeakConns:      res.PeakConnections,
		}
	}, nil
}

// runCell runs one area on one binary at one configuration.
func runCell(ctx context.Context, in *infra, a area, bin namedBinary, config string, round int, logDir string, sc scale) *cellResult {
	cr := &cellResult{
		Area: a.Name, Title: a.Title, Unit: a.Unit, Kind: string(a.Kind),
		Binary: bin.Label, Config: config, Round: round, VCPU: serverMachine.Cores, GeneratorApart: serverMachine.remote(), Topology: sc.topology().String(), StatementTrack: statementTrack(),
	}
	if a.Needs != nil {
		if why := a.Needs(bin.Label); why != "" {
			cr.Skipped = why
			return cr
		}
	}
	started := time.Now()
	defer func() { cr.WallSecs = time.Since(started).Seconds() }()

	if len(sc.Loads) > 0 && a.Kind == kindRate {
		a.Steps = sc.Loads
	}
	timeout := a.timeout(sc)
	cellCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	database := fmt.Sprintf("cap_%s_%s_%s_r%d", strings.ReplaceAll(a.Name, "-", "_"), strings.ReplaceAll(bin.Label, "-", "_"), config, round)
	if err := in.freshDatabase(cellCtx, database); err != nil {
		cr.Failed = err.Error()
		return cr
	}
	ep, err := startEndpoint(a.KeepBodies)
	if err != nil {
		cr.Failed = err.Error()
		return cr
	}
	e := &env{infra: in, endpoint: ep, database: database, scale: sc}
	e.diagEnv, e.diagOn = diag.FromEnv()
	e.diagLabel = fmt.Sprintf("%s__%s__%s__r%d", a.Name, bin.Label, config, round)
	defer e.stop(context.WithoutCancel(ctx))
	sequin, err := startFakeSequin()
	if err != nil {
		cr.Failed = err.Error()
		return cr
	}
	defer sequin.close()
	settings := mergeSettings(sequin.settings(), openEnqueueLimit(), a.Env, e.diagEnv.ServerSettings())
	if config == "pool200" {
		settings["DB_MAX_CONNS"] = "200"
	}
	maps.Copy(settings, sc.Env)
	srv, err := startServer(cellCtx, bin.Path, bin.Label, database, logDir, sc.topology(), settings)
	if err != nil {
		cr.Failed = err.Error()
		return cr
	}
	e.server = srv
	// A fresh server finishes its start-up work, migrations and the first relay
	// passes, in the first seconds; setup calls made in them are throttled.
	time.Sleep(3 * time.Second)
	e.client = newClient(srv.apis, 512)
	c := &cell{e: e, bin: bin, config: config, values: map[string]float64{}}
	c.circuits = c.openCircuits
	defer func() {
		for _, v := range slices.Backward(c.cleanup) {
			v()
		}
	}()

	step, err := a.Setup(cellCtx, c)
	if err != nil {
		cr.Failed = fmt.Sprintf("setup: %v", err)
		return cr
	}
	hold := a.Hold
	if hold == 0 {
		hold = stepHold
	}
	hold = sc.dur(hold)
	if a.Warmup {
		// The first requests of a fresh server meet cold pools and caches; a
		// short unrecorded load at the first step's rate gets them out of the
		// way of the measured steps.
		if _, err := step(cellCtx, a.Steps[0], min(hold, 6*time.Second)); err != nil {
			log.Printf("capacity: %s on %s warm-up: %v", a.Name, bin.Label, err)
		}
	}
	for _, load := range a.Steps {
		if !a.runsNext(cr.Steps, load) {
			continue
		}
		if cellCtx.Err() != nil {
			cr.Failed = fmt.Sprintf("cell timed out after %s", timeout)
			break
		}
		log.Printf("capacity: %s on %s (%s, round %d) step %g %s", a.Name, bin.Label, config, round, load, a.Unit)
		c.health = nil
		out, err := step(cellCtx, load, hold)
		out.Load, out.Health = load, c.health
		if err != nil {
			out.notef("step failed: %v", err)
			out.Held, out.Why = false, "step failed: "+err.Error()
			cr.Steps = append(cr.Steps, out)
			if cellCtx.Err() == nil && ctx.Err() == nil {
				continue
			}
			break
		}
		n, cerr := c.circuits(cellCtx)
		if cerr != nil {
			out.notef("circuit state not read: %v", cerr)
		}
		out.OpenCircuits = n
		out.judge(a)
		out.judgeHealth(a, sc.Health)
		if n > 0 {
			cr.Invalid = fmt.Sprintf("%d endpoint circuits were open after step %g", n, load)
		} else if out.robbed() {
			cr.Invalid = fmt.Sprintf("the host took %.0f%% of the CPU at step %g, which did not hold", out.Cost.BoxStolenPct, load)
		}
		cr.Steps = append(cr.Steps, out)
		log.Printf("capacity: %s on %s (%s, round %d) step %g: held=%v %s", a.Name, bin.Label, config, round, load, out.Held, out.Why)
		if cr.Invalid != "" {
			break
		}
	}
	cr.Values = c.values
	cr.finish()
	return cr
}

// finish fills the figures the report reads from the steps.
func (cr *cellResult) finish() {
	if len(cr.Steps) > 0 {
		first := cr.Steps[0]
		cr.Common = &first
	}
	for i := range cr.Steps {
		s := &cr.Steps[i]
		if s.Held && s.Load >= cr.MaxLoad {
			cr.MaxLoad = s.Load
			cr.MaxUnitsPerSec = s.UnitsPerSec
		}
	}
}

// roundsFor is how many rounds an area is measured: the asked count, or one for an area the
// run could not afford to repeat.
func roundsFor(name string, rounds int, single map[string]bool) int {
	if single[name] {
		return 1
	}
	return max(rounds, 1)
}

// parseSet reads a comma separated list into a set.
func parseSet(list string) map[string]bool {
	out := map[string]bool{}
	for name := range strings.SplitSeq(list, ",") {
		if name = strings.TrimSpace(name); name != "" {
			out[name] = true
		}
	}
	return out
}

// capacityPlan says how often each cell is measured.
type capacityPlan struct {
	// Rounds is how many times each cell runs, every round on a fresh database and server.
	Rounds int
	// Single names the areas that run one round only.
	Single map[string]bool
	// Resume skips the cells whose file already exists, so a run that stopped can go on.
	Resume bool
	// HealthGate names the binaries whose broken health limits fail the run; empty means all.
	HealthGate map[string]bool
}

// runCapacity runs the areas on every binary and configuration, one fresh
// database per cell. Round one measures every area before round two starts, so a
// run that has to stop early still holds one complete round, and the binaries'
// order rotates from area to area and from round to round.
func runCapacity(ctx context.Context, rawBins []string, only, configs, outDir string, sc scale, plan capacityPlan) error {
	areas, err := selectAreas(only)
	if err != nil {
		return err
	}
	bins := parseBinaries(rawBins)
	if err := os.MkdirAll(filepath.Join(outDir, "cells"), 0o750); err != nil {
		return fmt.Errorf("create %s: %w", outDir, err)
	}
	logDir := filepath.Join(outDir, "logs")
	if err := os.MkdirAll(logDir, 0o750); err != nil {
		return fmt.Errorf("create %s: %w", logDir, err)
	}
	in, err := startInfra(ctx, sc.DatabaseDelay)
	if err != nil {
		return err
	}
	defer in.close(context.WithoutCancel(ctx))

	var failures []healthFailure
	wanted := strings.Split(configs, ",")
	for round := 1; round <= max(plan.Rounds, 1); round++ {
		for idx := range areas {
			a := &areas[idx]
			if round > roundsFor(a.Name, plan.Rounds, plan.Single) {
				continue
			}
			for i := range wanted {
				// The order turns from round to round, so no configuration always runs first.
				config := strings.TrimSpace(wanted[(i+round-1)%len(wanted)])
				if config == "pool200" && !a.Tuned {
					continue
				}
				for _, bin := range order(bins, round, idx) {
					if ctx.Err() != nil {
						return fmt.Errorf("interrupted: %w", ctx.Err())
					}
					probe := &cellResult{Area: a.Name, Binary: bin.Label, Config: config, Round: round}
					if plan.Resume && cellDone(outDir, probe) {
						log.Printf("capacity: %s on %s (%s, round %d) is already measured", a.Name, bin.Label, config, round)
						done, err := loadCell(filepath.Join(outDir, "cells", cellFile(probe)))
						if err != nil {
							return err
						}
						failures = append(failures, done.healthFailures()...)
						continue
					}
					cr := runCell(ctx, in, *a, bin, config, round, logDir, sc.of(bin.Label))
					failures = append(failures, cr.healthFailures()...)
					if err := writeCell(outDir, cr); err != nil {
						return err
					}
					log.Printf("capacity: %s on %s (%s, round %d): max %g %s, %.0f runs/s%s", a.Name, bin.Label, config, round,
						cr.MaxLoad, a.Unit, cr.MaxUnitsPerSec, cellNote(cr))
				}
			}
		}
	}
	return healthGate(failures, plan.HealthGate)
}

func cellNote(cr *cellResult) string {
	switch {
	case cr.Skipped != "":
		return " (skipped: " + cr.Skipped + ")"
	case cr.Invalid != "":
		return " (INVALID: " + cr.Invalid + ")"
	case cr.Failed != "":
		return " (failed: " + cr.Failed + ")"
	}
	return ""
}

// cellFile is the name of the file a cell is written to.
func cellFile(cr *cellResult) string {
	return fmt.Sprintf("%s__%s__%s__r%d.json", cr.Area, cr.Binary, cr.Config, max(cr.Round, 1))
}

// cellDone reports whether the cell was already measured and written to dir.
func cellDone(dir string, cr *cellResult) bool {
	_, err := os.Stat(filepath.Join(dir, "cells", cellFile(cr)))
	return err == nil
}

func writeCell(dir string, cr *cellResult) error {
	data, err := json.MarshalIndent(cr, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal cell: %w", err)
	}
	name := cellFile(cr)
	if err := os.WriteFile(filepath.Join(dir, "cells", name), append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

func selectAreas(only string) ([]area, error) {
	all := allAreas()
	if only == "all" {
		return all, nil
	}
	var picked []area
	for name := range strings.SplitSeq(only, ",") {
		name = strings.TrimSpace(name)
		found := false
		for i := range all {
			if all[i].Name == name {
				picked = append(picked, all[i])
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("unknown area %q", name)
		}
	}
	return picked, nil
}

// openEnqueueLimit raises the runs a project may start a second, 500 by default.
// Most areas have one project, and a chain, a fan-out, a schedule or an event
// starts several runs for each unit of load, so a step above the limit would
// measure the refusals and not the engine.
func openEnqueueLimit() map[string]string {
	return map[string]string{
		"BACKPRESSURE_DEFAULT_MAX_TOKENS":     "1000000",
		"BACKPRESSURE_DEFAULT_REFILL_PER_SEC": "1000000",
	}
}
