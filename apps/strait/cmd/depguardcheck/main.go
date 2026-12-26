// Command depguardcheck generates the import rules in .golangci.yml and checks
// the source tree against them.
//
// Usage:
//
//	depguardcheck [-root apps/strait] [-write]
//
// See internal/depguardcheck/README.md.
package main

import (
	"os"

	"strait/internal/depguardcheck"
)

func main() {
	os.Exit(depguardcheck.Run(os.Args[1:], os.Stdout, os.Stderr))
}
