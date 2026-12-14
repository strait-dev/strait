//go:build loadtest

// Command workerfleet is one client process of the gateway load test (TestGatewayLoad in
// test/loadtest). The test starts it, or a person does on another machine. It connects to the
// test's control address, is told there which workers to run, and ends when they have left.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"strait/internal/loadtest"
)

func main() {
	control := flag.String("control", "", "host:port of the load test's control listener")
	name := flag.String("name", "", "name of this client in the test's messages (default: the host name)")
	flag.Parse()
	if err := run(*control, *name); err != nil {
		fmt.Fprintln(os.Stderr, "workerfleet:", err)
		os.Exit(1)
	}
}

func run(control, name string) error {
	if name == "" {
		name, _ = os.Hostname()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return loadtest.RunFleetClient(ctx, control, name)
}
