package approvals

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// DefaultTimeout is how long the approvers of a held action have when the
	// route names no time.
	DefaultTimeout = 7 * 24 * time.Hour
	// MaxTimeout bounds the whole wait of a held action, with its extension.
	MaxTimeout = 30 * 24 * time.Hour

	maxRouteName = 200
	maxApprovers = 100
)

const (
	reservedPrefix = "any:"
	// anyMember is everybody the approve permission is granted to, keys and
	// machines too. Only a pipeline step that names no approver gets it.
	anyMember = reservedPrefix + "member"
	// anyAdmin is every person whose role holds all permissions. An action no
	// route matches waits for them.
	anyAdmin = store.ApprovalAnyAdmin

	// apiKeyPrefix starts the actor id of an API key.
	apiKeyPrefix = "apikey:"
)

// TimeoutOutcome is what happens to an approval nobody answered in time.
type TimeoutOutcome string

const (
	// TimeoutReject ends the approval as expired. It is the default.
	TimeoutReject TimeoutOutcome = "reject"
	// TimeoutEscalate tells the escalation list at the timeout, gives everybody the
	// same time again, once, and then rejects.
	TimeoutEscalate TimeoutOutcome = "escalate"
	// TimeoutApprove approves without a person. Only the cost gate of a pipeline
	// step may ask for it, never a route.
	TimeoutApprove TimeoutOutcome = "approve"
)

// Route and Settings are stored as they are.
type (
	Route    = store.ApprovalRoute
	Settings = store.ApprovalSettings
	Subject  = store.ApprovalSubject
)

// prepareRoute fills the defaults of a route and refuses one that could leave an
// action waiting for nobody.
func prepareRoute(r Route) (Route, error) {
	r.Name = strings.TrimSpace(r.Name)
	if r.Name == "" || len(r.Name) > maxRouteName {
		return Route{}, invalid(ErrInvalidRoute, "name must have 1 to %d characters", maxRouteName)
	}
	err := checkSelector(r)
	if err != nil {
		return Route{}, err
	}
	if len(r.Approvers) == 0 {
		return Route{}, invalid(ErrInvalidRoute, "a route needs at least one approver")
	}
	if r.Approvers, err = checkApprovers(ErrInvalidRoute, r.Approvers); err != nil {
		return Route{}, err
	}
	if r.EscalateTo, err = checkApprovers(ErrInvalidRoute, r.EscalateTo); err != nil {
		return Route{}, err
	}
	for _, id := range append([]string{r.EnvironmentID}, r.ChannelIDs...) {
		if id != "" && uuid.Validate(id) != nil {
			return Route{}, invalid(ErrInvalidRoute, "%q is not an id", id)
		}
	}
	return prepareRouteTimes(r)
}

func checkSelector(r Route) error {
	set := slices.DeleteFunc([]string{r.ToolID, r.RiskTier, r.Tag}, func(selector string) bool { return selector == "" })
	if len(set) != 1 {
		return invalid(ErrInvalidRoute, "name one of a tool, a risk tier and a tag")
	}
	if r.RiskTier != "" && !slices.Contains([]string{"read", "write", "critical"}, r.RiskTier) {
		return invalid(ErrInvalidRoute, "risk tier %q is not read, write or critical", r.RiskTier)
	}
	if r.ToolID != "" && uuid.Validate(r.ToolID) != nil {
		return invalid(ErrInvalidRoute, "%q is not a tool id", r.ToolID)
	}
	return nil
}

func prepareRouteTimes(r Route) (Route, error) {
	r.Timeout, r.EscalateAfter = cmp.Or(r.Timeout, DefaultTimeout).Truncate(time.Second), r.EscalateAfter.Truncate(time.Second)
	r.TimeoutOutcome = cmp.Or(r.TimeoutOutcome, string(TimeoutReject))
	if r.Timeout <= 0 || r.Timeout > MaxTimeout {
		return Route{}, invalid(ErrInvalidRoute, "timeout must be at most %s", MaxTimeout)
	}
	if r.EscalateAfter < 0 || r.EscalateAfter >= r.Timeout {
		return Route{}, invalid(ErrInvalidRoute, "escalation must come before the timeout")
	}
	switch TimeoutOutcome(r.TimeoutOutcome) {
	case TimeoutReject:
		if (len(r.EscalateTo) > 0) != (r.EscalateAfter > 0) {
			return Route{}, invalid(ErrInvalidRoute, "an escalation needs both a list and a time")
		}
	case TimeoutEscalate:
		if len(r.EscalateTo) == 0 {
			return Route{}, invalid(ErrInvalidRoute, "timeout outcome escalate needs an escalation list")
		}
		if r.EscalateAfter > 0 {
			return Route{}, invalid(ErrInvalidRoute, "an approval escalates once: at a time, or at its timeout")
		}
		if 2*r.Timeout > MaxTimeout {
			return Route{}, invalid(ErrInvalidRoute, "timeout and its extension must be at most %s", MaxTimeout)
		}
	default:
		return Route{}, invalid(ErrInvalidRoute, "timeout outcome %q is not reject or escalate", r.TimeoutOutcome)
	}
	return r, nil
}

// CheckApprovers reports why a pipeline step cannot name the entries as its approvers.
func CheckApprovers(entries []string) error {
	_, err := checkApprovers(ErrInvalidRequest, entries)
	return err
}

// checkApprovers returns the entries without repeats. The reserved entries stand
// for everybody, so no caller may name them.
func checkApprovers(kind error, entries []string) ([]string, error) {
	if len(entries) > maxApprovers {
		return nil, invalid(kind, "at most %d approvers", maxApprovers)
	}
	kept := make([]string, 0, len(entries))
	for _, entry := range entries {
		role, isRole := strings.CutPrefix(entry, store.ApprovalRolePrefix)
		key, isKey := strings.CutPrefix(entry, apiKeyPrefix)
		switch {
		case entry == "" || strings.TrimSpace(entry) != entry || strings.HasPrefix(entry, reservedPrefix):
			return nil, invalid(kind, "%q is not an approver", entry)
		case isRole && uuid.Validate(role) != nil:
			return nil, invalid(kind, "%q is not a role id", role)
		case isKey && uuid.Validate(key) != nil:
			return nil, invalid(kind, "%q is not an API key id", key)
		case namesBareKey(entry):
			return nil, invalid(kind, "write an API key as %s%s", apiKeyPrefix, entry)
		case !slices.Contains(kept, entry):
			kept = append(kept, entry)
		}
	}
	return kept, nil
}

// namesBareKey says the entry is the public id of an API key without apiKeyPrefix. It would be kept as the id of a
// person nobody is, and the approval could not be answered.
func namesBareKey(entry string) bool {
	_, err := domain.ParseID(domain.IDPrefixAPIKey, entry)
	return err == nil
}

// mostSpecific returns the route that wins: one for the tool, then one for the
// risk tier, then one for a tag. Among equals the highest priority wins, then the
// lowest id. It reports false when routes is empty.
func mostSpecific(routes []Route) (Route, bool) {
	if len(routes) == 0 {
		return Route{}, false
	}
	return slices.MinFunc(routes, func(a, b Route) int {
		return cmp.Or(cmp.Compare(selectorRank(a), selectorRank(b)), cmp.Compare(b.Priority, a.Priority), cmp.Compare(a.ID, b.ID))
	}), true
}

func selectorRank(r Route) int {
	switch {
	case r.ToolID != "":
		return 0
	case r.RiskTier != "":
		return 1
	default:
		return 2
	}
}

// SaveRoute creates a route, or replaces the one whose id it carries. Approvals
// that already wait keep the approvers and times they started with, except that
// somebody the new route no longer names cannot answer them any more.
func SaveRoute(ctx context.Context, q *store.Queries, scope store.ProjectScope, r Route) (*Route, error) {
	ready, err := prepareRoute(r)
	if err != nil {
		return nil, err
	}
	saved, err := q.SaveApprovalRoute(ctx, scope, ready)
	if errors.Is(err, store.ErrApprovalRouteMissing) {
		return nil, ErrRouteNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("save route: %w", err)
	}
	return saved, nil
}

// ArchiveRoute stops a route from matching. Approvals that already wait on it go
// on as they are.
func ArchiveRoute(ctx context.Context, q *store.Queries, scope store.ProjectScope, routeID string) error {
	if uuid.Validate(routeID) != nil {
		return ErrRouteNotFound
	}
	err := q.ArchiveApprovalRoute(ctx, scope, routeID)
	if errors.Is(err, store.ErrApprovalRouteMissing) {
		return ErrRouteNotFound
	}
	if err != nil {
		return fmt.Errorf("archive route: %w", err)
	}
	return nil
}

// SaveSettings replaces the project's settings.
func SaveSettings(ctx context.Context, q *store.Queries, scope store.ProjectScope, s Settings) error {
	if err := checkSettings(s); err != nil {
		return err
	}
	if err := q.SaveApprovalSettings(ctx, scope, s); err != nil {
		return fmt.Errorf("save settings: %w", err)
	}
	return nil
}

// Routes returns the live routes of the project, oldest first. after is the id the
// last page ended with, or empty.
func (s *Service) Routes(ctx context.Context, scope store.ProjectScope, limit int, after string) ([]Route, error) {
	if after != "" && uuid.Validate(after) != nil {
		return nil, invalid(ErrInvalidRequest, "%q is not a page position", after)
	}
	return s.reads.ListApprovalRoutes(ctx, scope, limit, after)
}

// Route returns one live route of the project.
func (s *Service) Route(ctx context.Context, scope store.ProjectScope, routeID string) (*Route, error) {
	if uuid.Validate(routeID) != nil {
		return nil, ErrRouteNotFound
	}
	route, err := s.reads.GetApprovalRoute(ctx, scope, routeID)
	if errors.Is(err, store.ErrApprovalRouteMissing) {
		return nil, ErrRouteNotFound
	}
	return route, err
}

// SaveRoute is the package function SaveRoute on the queries of the service.
func (s *Service) SaveRoute(ctx context.Context, scope store.ProjectScope, r Route) (*Route, error) {
	return SaveRoute(ctx, s.reads, scope, r)
}

// ArchiveRoute is the package function ArchiveRoute on the queries of the service.
func (s *Service) ArchiveRoute(ctx context.Context, scope store.ProjectScope, routeID string) error {
	return ArchiveRoute(ctx, s.reads, scope, routeID)
}

// Settings returns the project's settings.
func (s *Service) Settings(ctx context.Context, scope store.ProjectScope) (Settings, error) {
	return s.reads.GetApprovalSettings(ctx, scope)
}

// SaveSettings is the package function SaveSettings on the queries of the service.
func (s *Service) SaveSettings(ctx context.Context, scope store.ProjectScope, settings Settings) error {
	return SaveSettings(ctx, s.reads, scope, settings)
}
