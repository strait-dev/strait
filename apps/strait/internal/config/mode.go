package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"strait/internal/domain"
)

// The modes of the one binary: which part of the server a process runs.
const (
	// ModeAPI serves the HTTP API.
	ModeAPI = "api"
	// ModeEngine claims and runs work, and runs every background loop.
	ModeEngine = "engine"
	// ModeGateway holds the gRPC streams of customer workers.
	ModeGateway = "gateway"
	// ModeAll is the other three in one process.
	ModeAll = "all"
)

// renamedModeWorker is what ModeEngine was called before it was named apart from
// a worker, which is the customer's process.
const renamedModeWorker = "worker"

const opsPortEnv = "OPS_PORT"

// Modes returns every mode.
func Modes() []string { return []string{ModeAPI, ModeEngine, ModeGateway, ModeAll} }

// ParseMode returns the mode named by s, the value of MODE or --mode.
func ParseMode(s string) (string, error) {
	for _, mode := range Modes() {
		if s == mode {
			return mode, nil
		}
	}
	if s == renamedModeWorker {
		return "", &domain.ConfigError{Field: "MODE", Message: fmt.Sprintf(
			"%q was renamed to %q; a deployment with customer workers also runs a %q", renamedModeWorker, ModeEngine, ModeGateway)}
	}
	return "", &domain.ConfigError{Field: "MODE", Message: fmt.Sprintf(
		"unknown mode %q: must be %s, %s, %s, or %s", s, ModeAPI, ModeEngine, ModeGateway, ModeAll)}
}

// HasOpsListener reports whether mode serves its health and metrics on the ops
// listener. The other modes serve them on the API port.
func HasOpsListener(mode string) bool { return mode == ModeEngine || mode == ModeGateway }

// OpsAddr is where the ops listener binds.
func OpsAddr(cfg *Config) string { return net.JoinHostPort(cfg.OpsBindAddr, strconv.Itoa(cfg.OpsPort)) }

// validateModeConfig checks the mode, and the ports the mode listens on.
func validateModeConfig(cfg *Config) error {
	mode, err := ParseMode(cfg.Mode)
	if err != nil {
		return err
	}
	if mode == ModeGateway && !cfg.GRPCEnabled {
		return &domain.ConfigError{Field: "GRPC_ENABLED", Message: "must be true in gateway mode, which serves nothing else"}
	}
	if !HasOpsListener(mode) {
		return nil
	}
	if cfg.OpsPort < 1 || cfg.OpsPort > 65535 {
		return &domain.ConfigError{Field: opsPortEnv, Message: mustBePort}
	}
	if mode == ModeGateway && cfg.OpsPort == cfg.GRPCPort {
		return &domain.ConfigError{Field: opsPortEnv, Message: "must differ from GRPC_PORT"}
	}
	if cfg.ProfilingEnabled && cfg.ProfilingManagementEnabled && cfg.OpsPort == cfg.ProfilingManagementPort {
		return &domain.ConfigError{Field: opsPortEnv, Message: "must differ from STRAIT_PROFILING_MANAGEMENT_PORT"}
	}
	return nil
}

// LocalReadinessURL is the readiness endpoint of the server that runs with this
// process's environment, for the health check of its container. modeOverride is
// the --mode the server was started with, empty when it takes MODE.
func LocalReadinessURL(modeOverride string) (string, error) {
	mode, err := ParseMode(firstSet(modeOverride, os.Getenv("MODE"), ModeAll))
	if err != nil {
		return "", err
	}
	if !HasOpsListener(mode) {
		return "http://" + net.JoinHostPort("localhost", firstSet(os.Getenv("PORT"), "8080")) + "/health/ready", nil
	}
	host := strings.TrimSpace(os.Getenv("OPS_BIND_ADDR"))
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "localhost"
	}
	return "http://" + net.JoinHostPort(host, firstSet(os.Getenv(opsPortEnv), "8081")) + "/readyz", nil
}

func firstSet(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
