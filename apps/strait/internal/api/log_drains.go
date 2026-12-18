package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/logdrain"
	"strait/internal/store"
	"strait/internal/usage"
)

func validateAuthConfig(authType string, config map[string]string) error {
	if config == nil {
		return nil
	}
	for k, v := range config {
		// Reject CR/LF/NUL anywhere in keys or values to prevent header
		// splitting / response injection at delivery time. The drain worker
		// replays these into req.Header.Set; even though net/http will
		// panic on CRLF in modern Go versions, we block the value at write
		// time so it never reaches the database in the first place.
		if hasHeaderInjectionChars(k) || hasHeaderInjectionChars(v) {
			return errors.New("auth_config entries must not contain CR, LF, or NUL characters")
		}
		if !isValidHeaderName(k) {
			return fmt.Errorf("auth_config key %q is not a valid HTTP header name", k)
		}
		if authType == domain.LogDrainAuthHeader && logdrain.IsProtectedHeader(k) {
			return fmt.Errorf("auth_config key %q is a protected HTTP header and cannot be used", k)
		}
	}
	return nil
}

// validateLogDrainShape checks that the drain's type is one Strait writes and that a vendor's drain has what
// the vendor authenticates it with. config is the whole auth config the drain will have.
func validateLogDrainShape(drainType, authType string, config map[string]string) error {
	if !slices.Contains(domain.LogDrainTypes(), drainType) {
		return fmt.Errorf("drain_type must be one of %s", strings.Join(domain.LogDrainTypes(), ", "))
	}
	switch {
	case drainType == domain.LogDrainTypeHTTP && authType == domain.LogDrainAuthToken:
		return errors.New("auth_type token is for the drain types datadog and splunk; use bearer, basic or header")
	case drainType == domain.LogDrainTypeHTTP:
		return nil
	case authType == domain.LogDrainAuthToken && strings.TrimSpace(config["token"]) == "":
		return fmt.Errorf("a %s drain needs its key in auth_config.token", drainType)
	case authType == domain.LogDrainAuthToken, authType == domain.LogDrainAuthHeader && len(config) > 0:
		return nil
	}
	return fmt.Errorf("a %s drain needs auth_type token with auth_config.token, or auth_type header with the headers to send", drainType)
}

// hasHeaderInjectionChars reports whether s contains any byte that would
// allow HTTP header splitting (\r, \n) or terminate a C string (\x00).
func hasHeaderInjectionChars(s string) bool {
	for i := range len(s) {
		switch s[i] {
		case '\r', '\n', 0:
			return true
		}
	}
	return false
}

// isValidHeaderName mirrors RFC 7230 token grammar for HTTP header names.
// Empty or names containing whitespace, control characters, or separators
// are rejected.
func isValidHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		// token character set: letters, digits, and !#$%&'*+-.^_`|~
		switch {
		case c >= 'a' && c <= 'z',
			c >= 'A' && c <= 'Z',
			c >= '0' && c <= '9',
			c == '!', c == '#', c == '$', c == '%', c == '&', c == '\'',
			c == '*', c == '+', c == '-', c == '.', c == '^', c == '_',
			c == '`', c == '|', c == '~':
			continue
		default:
			return false
		}
	}
	return true
}

// maxLevelFilterNames bounds a level_filter. There are four levels, so a longer
// list only repeats them.
const maxLevelFilterNames = 16

// parseLevelFilter returns the filter to store: each level once, in lowercase.
func parseLevelFilter(names []string) ([]string, error) {
	allowed := strings.Join(domain.LogLevels(), ", ")
	refuse := func(message string, details []string) error {
		return &typedAPIError{
			status:   http.StatusBadRequest,
			apiError: APIError{Code: ErrorCodeBadRequest, Message: message, Details: details},
		}
	}
	if len(names) > maxLevelFilterNames {
		return nil, refuse(fmt.Sprintf("level_filter takes at most %d names out of %s", maxLevelFilterNames, allowed), nil)
	}
	levels := make([]string, 0, len(names))
	var unknown []string
	for _, name := range names {
		level, ok := domain.ParseLogLevel(name)
		switch {
		case !ok:
			// The precision keeps a long name out of the answer.
			unknown = append(unknown, fmt.Sprintf("unknown level %.32q", name))
		case !slices.Contains(levels, level):
			levels = append(levels, level)
		}
	}
	if len(unknown) > 0 {
		return nil, refuse("level_filter takes only "+allowed, unknown)
	}
	return levels, nil
}

type CreateLogDrainRequest struct {
	ProjectID   string            `json:"project_id" validate:"required"`
	Name        string            `json:"name" validate:"required,max=255"`
	DrainType   string            `json:"drain_type" validate:"required" enum:"http,datadog,splunk" doc:"The shape of the requests: http sends a JSON array, datadog the v2 logs intake and splunk the HTTP Event Collector."`
	EndpointURL string            `json:"endpoint_url" validate:"required"`
	AuthType    string            `json:"auth_type" validate:"required" doc:"none, bearer, basic or header. token is for datadog and splunk: auth_config.token is the API key or the collector token."`
	AuthConfig  map[string]string `json:"auth_config,omitempty"`
	LevelFilter []string          `json:"level_filter,omitempty" doc:"Levels to send: debug, info, warn or error, in any case. Empty sends every level."`
	Enabled     *bool             `json:"enabled,omitempty"`
}
type UpdateLogDrainRequest struct {
	Name        *string           `json:"name,omitempty"`
	DrainType   *string           `json:"drain_type,omitempty" enum:"http,datadog,splunk" doc:"The shape of the requests. A vendor type needs the auth config the vendor reads."`
	EndpointURL *string           `json:"endpoint_url,omitempty"`
	AuthType    *string           `json:"auth_type,omitempty"`
	AuthConfig  map[string]string `json:"auth_config,omitempty"`
	LevelFilter []string          `json:"level_filter,omitempty" doc:"Levels to send: debug, info, warn or error, in any case. Replaces the filter; empty sends every level."`
	Enabled     *bool             `json:"enabled,omitempty" doc:"true turns on a drain that is off, also one Strait stopped. It goes on with the oldest run that still waits for it."`
}

type (
	CreateLogDrainInput  struct{ Body CreateLogDrainRequest }
	CreateLogDrainOutput struct{ Body *domain.LogDrain }
)

// redactLogDrainAuth returns a shallow copy of d with auth_config values
// replaced by a fixed redaction token. Keys are preserved so callers can see
// the structure (e.g., which header names were configured) without ever
// reading the secret back. The original drain is not mutated.
func redactLogDrainAuth(d *domain.LogDrain) *domain.LogDrain {
	if d == nil {
		return nil
	}
	out := *d
	out.EndpointURL = httputil.RedactURLForLog(d.EndpointURL)
	if len(d.AuthConfig) > 0 {
		out.AuthConfig = make(map[string]string, len(d.AuthConfig))
		for k := range d.AuthConfig {
			out.AuthConfig[k] = "***"
		}
	}
	return &out
}

func redactLogDrainList(in []domain.LogDrain) []domain.LogDrain {
	if len(in) == 0 {
		return []domain.LogDrain{}
	}
	out := make([]domain.LogDrain, len(in))
	for i := range in {
		out[i] = *redactLogDrainAuth(&in[i])
	}
	return out
}

// requireProjectWideLogDrainAccess refuses an environment-bound key every log
// drain route. A drain is a project-level sink that forwards the events of every
// environment's runs, so a key limited to one environment must neither read
// where they go nor point it somewhere else.
func requireProjectWideLogDrainAccess(ctx context.Context) error {
	if environmentIDFromContext(ctx) != "" {
		return huma.Error403Forbidden("log drains require a project-wide key")
	}
	return nil
}

func (s *Server) handleCreateLogDrain(ctx context.Context, input *CreateLogDrainInput) (*CreateLogDrainOutput, error) {
	req := input.Body
	if err := requireNamedProject(ctx, req.ProjectID); err != nil {
		return nil, err
	}
	if err := requireProjectWideLogDrainAccess(ctx); err != nil {
		return nil, err
	}
	if err := s.validateLogDrainURL(ctx, req.EndpointURL); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := validateAuthConfig(req.AuthType, req.AuthConfig); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := validateLogDrainShape(req.DrainType, req.AuthType, req.AuthConfig); err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	levels, err := parseLevelFilter(req.LevelFilter)
	if err != nil {
		return nil, err
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	drain := &domain.LogDrain{ID: domain.NewIDString(), ProjectID: req.ProjectID, Name: req.Name, DrainType: req.DrainType, EndpointURL: req.EndpointURL, AuthType: req.AuthType, AuthConfig: req.AuthConfig, LevelFilter: levels, Enabled: enabled}
	drain.Settle(enabled)
	if err := s.admitCreate(ctx, req.ProjectID, usage.LimitLogDrains); err != nil {
		return nil, err
	}
	if err := s.logDrainStore().CreateLogDrain(ctx, drain); err != nil {
		return nil, internalError("failed to create log drain", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionLogDrainCreated, "log_drain", drain.ID, map[string]any{
		fieldName:       drain.Name,
		"drain_type":    drain.DrainType,
		"endpoint_host": urlHost(drain.EndpointURL),
		"auth_type":     drain.AuthType,
		fieldEnabled:    drain.Enabled,
	})
	return &CreateLogDrainOutput{Body: redactLogDrainAuth(drain)}, nil
}

type (
	ListLogDrainsInput  struct{}
	ListLogDrainsOutput struct{ Body []domain.LogDrain }
)

func (s *Server) handleListLogDrains(ctx context.Context, _ *ListLogDrainsInput) (*ListLogDrainsOutput, error) {
	if err := requireProjectWideLogDrainAccess(ctx); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	drains, err := s.logDrainStore().ListLogDrainsScoped(ctx, scope)
	if err != nil {
		return nil, internalError("failed to list log drains", err)
	}
	return &ListLogDrainsOutput{Body: redactLogDrainList(drains)}, nil
}

type GetLogDrainInput struct {
	DrainID string `path:"drainID"`
}
type GetLogDrainOutput struct{ Body *domain.LogDrain }

func (s *Server) handleGetLogDrain(ctx context.Context, input *GetLogDrainInput) (*GetLogDrainOutput, error) {
	if err := requireProjectWideLogDrainAccess(ctx); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	drain, err := s.logDrainStore().GetLogDrainScoped(ctx, scope, input.DrainID)
	if err != nil {
		if errors.Is(err, store.ErrLogDrainNotFound) {
			return nil, huma.Error404NotFound("log drain not found")
		}
		return nil, internalError("failed to get log drain", err)
	}
	return &GetLogDrainOutput{Body: redactLogDrainAuth(drain)}, nil
}

type UpdateLogDrainInput struct {
	DrainID string `path:"drainID"`
	Body    UpdateLogDrainRequest
}
type UpdateLogDrainOutput struct{ Body *domain.LogDrain }

func (s *Server) handleUpdateLogDrain(ctx context.Context, input *UpdateLogDrainInput) (*UpdateLogDrainOutput, error) {
	if err := requireProjectWideLogDrainAccess(ctx); err != nil {
		return nil, err
	}
	drainID := input.DrainID
	projectID := projectIDFromContext(ctx)
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	req := input.Body
	patch, err := s.logDrainPatch(ctx, scope, drainID, &req)
	if err != nil {
		return nil, err
	}
	if err := s.logDrainStore().UpdateLogDrain(ctx, drainID, projectID, patch); err != nil {
		if errors.Is(err, store.ErrLogDrainNotFound) {
			return nil, huma.Error404NotFound("log drain not found")
		}
		return nil, internalError("failed to update log drain", err)
	}
	drain, err := s.logDrainStore().GetLogDrainScoped(ctx, scope, drainID)
	if err != nil {
		return nil, internalError("failed to get updated log drain", err)
	}
	// The auth config is redacted from the entry.
	changedFields := slices.DeleteFunc(slices.Collect(maps.Keys(patch)), func(k string) bool { return k == "auth_config" })
	s.emitAuditEvent(ctx, domain.AuditActionLogDrainUpdated, "log_drain", drainID, map[string]any{
		fieldName:             drain.Name,
		"endpoint_host":       urlHost(drain.EndpointURL),
		fieldChangedFields:    changedFields,
		"auth_config_changed": req.AuthConfig != nil,
	})
	return &UpdateLogDrainOutput{Body: redactLogDrainAuth(drain)}, nil
}

// logDrainPatch is the columns an update writes.
func (s *Server) logDrainPatch(ctx context.Context, scope store.ProjectScope, drainID string, req *UpdateLogDrainRequest) (map[string]any, error) {
	patch := make(map[string]any)
	if req.Name != nil {
		patch[fieldName] = *req.Name
	}
	if req.EndpointURL != nil {
		if err := s.checkNewLogDrainAddress(ctx, scope, drainID, req); err != nil {
			return nil, err
		}
		patch["endpoint_url"] = *req.EndpointURL
	}
	if req.DrainType != nil || req.AuthType != nil || req.AuthConfig != nil {
		if err := s.patchLogDrainShape(ctx, scope, drainID, req, patch); err != nil {
			return nil, err
		}
	}
	if req.LevelFilter != nil {
		levels, err := parseLevelFilter(req.LevelFilter)
		if err != nil {
			return nil, err
		}
		patch["level_filter"] = levels
	}
	if req.Enabled != nil {
		patch[fieldEnabled] = *req.Enabled
	}
	if len(patch) == 0 {
		return nil, huma.Error400BadRequest("no fields to update")
	}
	return patch, nil
}

// checkNewLogDrainAddress refuses an address a drain may not send to, and one that would send the stored
// credential of the drain elsewhere, unless the caller may write secrets. An update that brings its own auth config
// replaces the stored one, so it sends nothing the caller does not have. The auth type does not count:
// the config stays stored under "none" and a later update could turn it back on.
func (s *Server) checkNewLogDrainAddress(ctx context.Context, scope store.ProjectScope, drainID string, req *UpdateLogDrainRequest) error {
	if err := s.validateLogDrainURL(ctx, *req.EndpointURL); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if req.AuthConfig != nil || s.hasProjectPermission(ctx, domain.ScopeSecretsWrite) {
		return nil
	}
	drain, err := s.logDrainStore().GetLogDrainScoped(ctx, scope, drainID)
	if err != nil {
		if errors.Is(err, store.ErrLogDrainNotFound) {
			return huma.Error404NotFound("log drain not found")
		}
		return internalError("failed to get log drain", err)
	}
	if len(drain.AuthConfig) > 0 && drain.EndpointURL != *req.EndpointURL {
		return huma.Error403Forbidden("changing the address of a log drain with a stored credential requires secrets:write, or a new auth_config in the same request")
	}
	return nil
}

// patchLogDrainShape checks the type and the auth the drain will have, which are the stored ones where the
// request does not change them, and adds the changed ones to the patch.
func (s *Server) patchLogDrainShape(ctx context.Context, scope store.ProjectScope, drainID string, req *UpdateLogDrainRequest, patch map[string]any) error {
	drain, err := s.logDrainStore().GetLogDrainScoped(ctx, scope, drainID)
	if err != nil {
		if errors.Is(err, store.ErrLogDrainNotFound) {
			return huma.Error404NotFound("log drain not found")
		}
		return internalError("failed to get log drain", err)
	}
	if req.AuthType != nil {
		drain.AuthType = *req.AuthType
		patch["auth_type"] = drain.AuthType
	}
	if req.AuthConfig != nil {
		drain.AuthConfig = req.AuthConfig
		authJSON, _ := json.Marshal(req.AuthConfig) //nolint:errchkjson // A map of strings always marshals.
		patch["auth_config"] = authJSON
	}
	if req.DrainType != nil {
		drain.DrainType = *req.DrainType
		patch["drain_type"] = drain.DrainType
	}
	// A new auth type gives the stored config another meaning, so the config is checked with it.
	if err := validateAuthConfig(drain.AuthType, drain.AuthConfig); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	if err := validateLogDrainShape(drain.DrainType, drain.AuthType, drain.AuthConfig); err != nil {
		return huma.Error400BadRequest(err.Error())
	}
	return nil
}

type DeleteLogDrainInput struct {
	DrainID string `path:"drainID"`
}

func (s *Server) handleDeleteLogDrain(ctx context.Context, input *DeleteLogDrainInput) (*struct{}, error) {
	if err := requireProjectWideLogDrainAccess(ctx); err != nil {
		return nil, err
	}
	projectID := projectIDFromContext(ctx)
	if err := s.logDrainStore().DeleteLogDrain(ctx, input.DrainID, projectID); err != nil {
		if errors.Is(err, store.ErrLogDrainNotFound) {
			return nil, huma.Error404NotFound("log drain not found")
		}
		return nil, internalError("failed to delete log drain", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionLogDrainDeleted, "log_drain", input.DrainID, nil)
	return noBody[struct{}]()
}
