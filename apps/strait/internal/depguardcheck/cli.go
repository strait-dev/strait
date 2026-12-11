package depguardcheck

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Exit codes returned by Run.
const (
	ExitClean    = 0
	ExitFindings = 1
	ExitError    = 2
)

// Run is the depguardcheck command. Without -write it checks the tree, the
// allow-list, and the configuration under -root. With -write it first rewrites
// the depguard block of the configuration. It returns the process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("depguardcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	root := fs.String("root", ".", "Go module root, apps/strait")
	write := fs.Bool("write", false, "regenerate the depguard block of "+ConfigFile)
	if err := fs.Parse(args); err != nil {
		return ExitError
	}

	findings, err := run(*root, *write)
	if err != nil {
		fmt.Fprintf(stderr, "depguardcheck: %v\n", err)
		return ExitError
	}
	for _, f := range findings {
		fmt.Fprintln(stdout, f)
	}
	if len(findings) > 0 {
		fmt.Fprintf(stdout, "depguardcheck: %d finding(s)\n", len(findings))
		return ExitFindings
	}
	fmt.Fprintln(stdout, "depguardcheck: ok")
	return ExitClean
}

func run(root string, write bool) ([]Finding, error) {
	edges, err := LoadAllowList(filepath.Join(root, filepath.FromSlash(AllowListFile)))
	if err != nil {
		return nil, err
	}
	units := Units()

	path := filepath.Join(root, ConfigFile)
	config, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read configuration: %w", err)
	}
	if write {
		updated, err := ReplaceBlock(string(config), Generate(units, edges))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if err := os.WriteFile(path, []byte(updated), 0o600); err != nil { //nolint:gosec // the operator names the module to write
			return nil, fmt.Errorf("write configuration: %w", err)
		}
		config = []byte(updated)
	}

	findings, err := Check(root, units, edges)
	if err != nil {
		return nil, err
	}
	return append(findings, CheckConfig(string(config), units, edges)...), nil
}
