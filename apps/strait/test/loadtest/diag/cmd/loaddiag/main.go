// Command loaddiag attaches to a running Postgres and Strait server for a fixed
// time and writes the wait-event, statement and pprof report of that window; its
// compare subcommand lines two reports up statement by statement.
//
//	loaddiag record -dsn postgres://... -statements-dsn postgres://.../postgres \
//	    -pprof-url http://127.0.0.1:8080 -secret $STRAIT_PROFILING_SECRET \
//	    -duration 40s -runs 12000 -out ./diag -label v2-300
//	loaddiag compare ./diag/master-300.diag.json ./diag/v2-300.diag.json
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"strait/test/loadtest/diag"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "loaddiag:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: loaddiag record or compare, then its flags")
	}
	switch args[0] {
	case "record":
		return record(args[1:])
	case "compare":
		return compare(args[1:])
	default:
		return fmt.Errorf("unknown command %q (record or compare)", args[0])
	}
}

func record(args []string) error {
	fs := flag.NewFlagSet("record", flag.ContinueOnError)
	cfg := diag.Config{}
	fs.StringVar(&cfg.DSN, "dsn", "", "database under load (required)")
	fs.StringVar(&cfg.StatementsDSN, "statements-dsn", "", "database that has pg_stat_statements created (default: -dsn)")
	fs.DurationVar(&cfg.SampleEvery, "sample", 0, "wait sampling interval (default 50ms)")
	fs.IntVar(&cfg.TopN, "top", 0, "rows per ranked table (default 25)")
	fs.StringVar(&cfg.PprofURL, "pprof-url", "", "server base URL; empty skips profiles")
	fs.StringVar(&cfg.PprofSecret, "secret", os.Getenv("STRAIT_PROFILING_SECRET"), "profiling secret (default $STRAIT_PROFILING_SECRET)")
	fs.IntVar(&cfg.CPUSeconds, "cpu-seconds", 0, "CPU profile length, at most 30 (default 20)")
	fs.DurationVar(&cfg.CPUDelay, "cpu-delay", 0, "wait before the CPU profile (default 5s)")
	duration := fs.Duration("duration", 30*time.Second, "length of the window")
	runs := fs.Int("runs", 0, "runs created in the window, for per-run figures")
	out := fs.String("out", "diag", "output directory")
	label := fs.String("label", "run", "file name prefix")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	session, err := diag.Start(ctx, cfg)
	if err != nil {
		return err
	}
	select {
	case <-time.After(*duration):
	case <-ctx.Done():
	}
	report, err := session.Stop(context.WithoutCancel(ctx), *runs)
	if err != nil {
		return err
	}
	paths, err := report.WriteFiles(*out, *label)
	if err != nil {
		return err
	}
	for _, p := range paths {
		fmt.Println(p)
	}
	return nil
}

func compare(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: loaddiag compare <base>.diag.json <other>.diag.json")
	}
	a, err := diag.ReadReport(args[0])
	if err != nil {
		return err
	}
	b, err := diag.ReadReport(args[1])
	if err != nil {
		return err
	}
	fmt.Print(diag.Compare(a, b))
	return nil
}
