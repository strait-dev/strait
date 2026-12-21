package main

import (
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"strait/internal/config"
)

// modeFlagUsage describes --mode on every command that takes it.
const modeFlagUsage = "run mode: api, engine, gateway, or all (overrides MODE env)"

func newRootCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:           "strait",
		Short:         "Strait server runtime",
		Long:          "Strait job orchestration server. Runs in api, engine, gateway, or all mode.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServe(cmd.Context(), "")
		},
	}

	cmd.AddCommand(newServeCommand())
	cmd.AddCommand(newServerCommand())
	cmd.AddCommand(newMigrateCommand())
	cmd.AddCommand(newVersionCommand())
	cmd.AddCommand(newHealthCommand())
	cmd.AddCommand(newSeedDevCommand())

	rawArgs := os.Args[1:]
	cmd.SetArgs(normalizeLegacyArgs(rawArgs))

	return cmd
}

func normalizeLegacyArgs(args []string) []string {
	if len(args) == 0 {
		return args
	}

	subcommands := map[string]struct{}{
		serveCommand:   {},
		"server":       {},
		"migrate":      {},
		"version":      {},
		"health":       {},
		seedDevCommand: {},
		"help":         {},
	}

	first := args[0]
	if _, ok := subcommands[first]; ok {
		return args
	}

	if strings.HasPrefix(first, "-") || containsModeFlag(args) {
		return append([]string{serveCommand}, args...)
	}

	return args
}

func containsModeFlag(args []string) bool {
	for i := range args {
		if args[i] == "--mode" || strings.HasPrefix(args[i], "--mode=") {
			return true
		}
	}

	return false
}

func newServeCommand() *cobra.Command {
	var mode string

	cmd := &cobra.Command{
		Use:   serveCommand,
		Short: "Start strait server components",
		Long:  "Starts strait runtime in api, engine, gateway, or all mode.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServe(cmd.Context(), mode)
		},
	}

	cmd.Flags().StringVar(&mode, "mode", "", modeFlagUsage)

	return cmd
}

func newHealthCommand() *cobra.Command {
	var quiet bool
	var healthURL, mode string

	cmd := &cobra.Command{
		Use:   "health",
		Short: "Check strait readiness",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if healthURL == "" {
				url, err := config.LocalReadinessURL(mode)
				if err != nil {
					return err
				}
				healthURL = url
			}
			req, err := http.NewRequestWithContext(cmd.Context(), http.MethodGet, healthURL, http.NoBody)
			if err != nil {
				return fmt.Errorf("create health request: %w", err)
			}

			client := &http.Client{Timeout: 5 * time.Second}
			resp, err := client.Do(req)
			if err != nil {
				return fmt.Errorf("readiness check failed: %w", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
				return fmt.Errorf("readiness check returned HTTP %d", resp.StatusCode)
			}
			if !quiet {
				fmt.Fprintln(cmd.OutOrStdout(), "ok")
			}
			return nil
		},
	}

	cmd.Flags().BoolVar(&quiet, "quiet", false, "suppress success output")
	cmd.Flags().StringVar(&healthURL, "url", "", "readiness URL (default: that of the server with this environment)")
	cmd.Flags().StringVar(&mode, "mode", "", "mode the server was started with (overrides MODE env)")

	return cmd
}

func newVersionCommand() *cobra.Command {
	var short bool

	cmd := &cobra.Command{
		Use:   "version",
		Short: "Print version information",
		RunE: func(_ *cobra.Command, _ []string) error {
			if short {
				fmt.Println(version)
				return nil
			}

			fmt.Printf("version: %s\n", version)
			fmt.Printf("commit: %s\n", commit)
			fmt.Printf("date: %s\n", date)
			fmt.Printf("go: %s\n", runtime.Version())
			fmt.Printf("os/arch: %s/%s\n", runtime.GOOS, runtime.GOARCH)
			return nil
		},
	}

	cmd.Flags().BoolVar(&short, "short", false, "print only the version number")

	return cmd
}
