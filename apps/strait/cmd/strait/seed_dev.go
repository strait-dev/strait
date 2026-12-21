package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	"strait/internal/config"
	"strait/internal/projects"
)

const (
	seedDevCommand = "seed-dev"
	// seedDevEnvironment is the only STRAIT_ENV the seed runs under.
	seedDevEnvironment = "development"
)

// errSeedNotDevelopment refuses a seed outside development. It leaves the database as it was.
var errSeedNotDevelopment = errors.New("seed-dev runs only with STRAIT_ENV=development")

// seedDevResult is the one JSON object the seed prints on stdout.
type seedDevResult struct {
	OrganizationID string `json:"organization_id"`
	ProjectID      string `json:"project_id"`
	APIKey         string `json:"api_key"`
}

func newSeedDevCommand() *cobra.Command {
	return &cobra.Command{
		Use:   seedDevCommand,
		Short: "Create a development organization, project and API key on an empty database",
		Long: "Creates an organization, a project and an API key with every project permission, and prints them as one " +
			"JSON object on stdout. It refuses unless STRAIT_ENV=development and the database has no organization and no " +
			"project. It reads DATABASE_URL and the rest of the configuration from the environment, as serve does.",
		Args: cobra.NoArgs,
		// stdout carries the JSON object and nothing else: no usage text after a refusal.
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			slog.SetDefault(slog.New(slog.NewTextHandler(cmd.ErrOrStderr(), nil)))
			// The environment is checked before the configuration, so a production deploy is refused for what it
			// is, whatever else its configuration lacks.
			if err := checkSeedEnvironment(os.Getenv("STRAIT_ENV")); err != nil {
				return err
			}
			cfg, err := config.LoadForMode("")
			if err != nil {
				return fmt.Errorf("load config: %w", err)
			}
			if err := checkSeedEnvironment(cfg.DeploymentEnvironment); err != nil {
				return err
			}
			return runSeedDev(cmd.Context(), cfg, cmd.OutOrStdout())
		},
	}
}

// checkSeedEnvironment refuses every STRAIT_ENV but development, before the seed opens a connection.
func checkSeedEnvironment(env string) error {
	if env != seedDevEnvironment {
		return errSeedNotDevelopment
	}
	return nil
}

// writeSeedResult prints the seed as one line of JSON.
func writeSeedResult(stdout io.Writer, seed projects.DevelopmentSeed) error {
	//nolint:gosec // G117: the seed prints the key it made, once, to the developer who ran it; no other answer has it.
	body, err := json.Marshal(seedDevResult{OrganizationID: seed.OrganizationID, ProjectID: seed.ProjectID, APIKey: seed.APIKey})
	if err != nil {
		return fmt.Errorf("write the seed: %w", err)
	}
	if _, err := fmt.Fprintln(stdout, string(body)); err != nil {
		return fmt.Errorf("write the seed: %w", err)
	}
	return nil
}
