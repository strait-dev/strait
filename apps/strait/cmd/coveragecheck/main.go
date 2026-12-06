// Command coveragecheck validates the coverage matrices of the Strait v2 plan
// against the Go tests in this repository.
//
// Usage:
//
//	coveragecheck -coverage <matrices dir> -src apps/strait
//
// It prints the first 20 problems and exits 1 when any check fails. See
// internal/coveragecheck/README.md for the checks.
package main

import (
	"os"

	"strait/internal/coveragecheck"
)

func main() {
	os.Exit(coveragecheck.Run(os.Args[1:], os.Stdout, os.Stderr))
}
