package rest

import (
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
)

// Plane is a door of the API: who comes through it, and every middleware that runs before the route's own. The
// zero value is not a plane.
type Plane int

const (
	_ Plane = iota
	// PlanePublic asks nothing of the caller.
	PlanePublic
	// PlaneDeviceLogin is the sign-in of the CLI, which has no key yet.
	PlaneDeviceLogin
	// PlaneStream is the server-sent events. It has no time limit and no transaction, and a browser may put its
	// token in the query. Each of its routes is under a section.
	PlaneStream
	// PlaneDownload is the files of a run. A large value does not fit the transaction and the time limit of
	// PlaneCustomer, and is not JSON.
	PlaneDownload
	// PlaneSupportBundle is the debug bundle, which a support key may read too. The transaction of PlaneCustomer
	// would keep the whole bundle in memory.
	PlaneSupportBundle
	// PlaneOrganization is the routes across the projects of an organization.
	PlaneOrganization
	// PlaneInstance is the operator of the server. Only the internal secret opens it: every other caller gets the
	// answer of a path that does not exist.
	PlaneInstance
	// PlaneCustomer is every other route of /v2: an API key, a session or the internal secret, in a transaction
	// of the project.
	PlaneCustomer
	// PlaneRun is the routes a customer's code calls with the token of its run.
	PlaneRun
	// PlaneWorkflowCall is the step routes of a workflow run. Their handlers read the token of the call.
	PlaneWorkflowCall
)

func (p Plane) String() string {
	names := []string{
		"public", "device login", "stream", "download", "support bundle", "organization", "instance", "customer", "run", "workflow call",
	}
	if !p.valid() {
		return "unknown"
	}
	return names[p-PlanePublic]
}

func (p Plane) valid() bool { return p >= PlanePublic && p <= PlaneWorkflowCall }

// security is how a caller of the plane signs in, as the OpenAPI file says it.
func (p Plane) security() []map[string][]string {
	if p == PlanePublic || p == PlaneDeviceLogin {
		return nil
	}
	if p == PlaneInstance {
		return []map[string][]string{{securitySchemeInternalSecret: {}}}
	}
	return bearerSecurity
}

// doorPermission is the permission that the door itself checks, or none.
func doorPermission(p Plane) Permission {
	switch p {
	case PlaneDownload, PlaneSupportBundle:
		return Needs(domain.PermissionRunsRead)
	case PlaneInstance:
		return NeedsInternalSecret
	case PlanePublic, PlaneDeviceLogin, PlaneStream, PlaneOrganization, PlaneCustomer, PlaneRun, PlaneWorkflowCall:
	}
	return Permission{}
}

// The version prefix of the API and the planes under it.
const (
	apiPrefix          = "/v2"
	sdkPrefix          = apiPrefix + "/sdk"
	instancePrefix     = apiPrefix + "/instance"
	organizationPrefix = apiPrefix + "/organizations"
)

// owns reports whether the plane may serve the path. The routes of the run tokens and of the instance are under
// prefixes of their own, where no other plane puts a route: a caller of the API finds nothing there.
func (p Plane) owns(path string) bool {
	switch {
	case strings.HasPrefix(path, sdkPrefix+"/"):
		return p == PlaneRun || p == PlaneWorkflowCall
	case strings.HasPrefix(path, instancePrefix+"/"):
		return p == PlaneInstance
	default:
		return true
	}
}

// Guard is a middleware with the name that the chain of an operation gives it.
type Guard struct {
	Name string
	Wrap func(http.Handler) http.Handler
}

// prefix is the path under which a request passes the plane's middleware, also when no route answers it. A plane
// without one runs them only once a route matched.
func (p Plane) prefix() string {
	switch p {
	case PlaneOrganization:
		return organizationPrefix + "/{organization_id}"
	case PlaneInstance:
		return instancePrefix
	case PlaneCustomer:
		return apiPrefix
	case PlaneRun:
		return sdkPrefix + "/runs/{run_id}"
	case PlanePublic, PlaneDeviceLogin, PlaneStream, PlaneDownload, PlaneSupportBundle, PlaneWorkflowCall:
		return ""
	}
	return ""
}

// level is a place in the router that operations are added to.
type level struct {
	plane Plane
	// home is the prefix of the section, or else of the plane, whose operations go here.
	home string
	// base is the path of the router, which the paths added to it leave out.
	base string
	// chain is what runs on the router already, and late what each of its routes adds after the ids of the path
	// are checked.
	chain, late []Guard
	// permitted is true when the permission is checked already.
	permitted bool
}

// mount adds every operation to the router behind its plane.
//
// The middleware of a plane or a section runs before the ids of the path are checked; the project, the
// permission, the idempotency and the limit of one operation run after that, in this order.
func (t *Table) mount(r chi.Router, timeout time.Duration) {
	s, limits := t.server, t.limits
	inTime := Guard{"requestTimeout", requestTimeoutMiddleware(timeout)}
	signedIn := Guard{"apiKeyOrSecretAuth", s.apiKeyOrSecretAuth}
	projectScope := Guard{"projectContextMiddleware", s.projectContextMiddleware}
	projectLimit := Guard{"projectRateLimit", s.projectRateLimit}
	acceptsJSON := Guard{"requireJSONAccept", requireJSONAccept}
	sendsJSON := Guard{"requireJSONContentType", requireJSONContentType}
	transaction := Guard{"rlsTxMiddleware", s.rlsTxMiddleware}
	usage := Guard{"usageHeaders", s.usageHeaders}
	sdkHeaders := Guard{"sdkResponseHeaders", s.sdkResponseHeaders}

	openRoute := Guard{"addressRateLimit", limits.countOpenRoute}

	t.open(r, level{plane: PlanePublic}, openRoute)
	t.open(r, level{plane: PlaneDeviceLogin},
		openRoute,
		acceptsJSON, sendsJSON,
		Guard{"cliAuthRateLimit", limits.perCaller(cliAuthRateLimitRequests, cliAuthRateLimitWindow)},
		inTime)
	// The token of a stream is read before the key, which refuses a request without one.
	for _, section := range t.sections {
		if section.Plane == PlaneStream {
			t.route(r, level{plane: PlaneStream, home: section.Prefix},
				Guard{"sseTokenAuth", s.sseTokenAuth}, signedIn, projectScope, projectLimit)
		}
	}
	t.open(r, level{plane: PlaneDownload}, signedIn, projectScope, projectLimit)
	t.open(r, level{plane: PlaneSupportBundle},
		acceptsJSON, Guard{"supportKeyFirst", s.supportKeyFirst}, signedIn, projectScope, projectLimit, usage)
	t.open(r, level{plane: PlaneOrganization},
		signedIn, acceptsJSON, sendsJSON, projectLimit, transaction, inTime)
	// A suspended project does not stop the operator, who is the one to resume it.
	t.open(r, level{plane: PlaneInstance},
		Guard{"instanceSecretAuth", s.instanceSecretAuth}, acceptsJSON, sendsJSON, projectLimit, transaction, inTime)
	t.open(r, level{plane: PlaneCustomer},
		signedIn, acceptsJSON, sendsJSON, projectLimit, usage,
		Guard{"storeLargePayloads", s.storeLargePayloads(limits.trigger, limits.bulkTrigger)},
		transaction, inTime, Guard{"refuseUnwritableProject", s.refuseUnwritableProject})
	r.Route(sdkPrefix, func(r chi.Router) {
		sdk := level{base: sdkPrefix, chain: []Guard{{"requireSDKJSON", requireSDKJSON}, inTime}}
		use(r, sdk.chain)
		sdk.plane, sdk.late = PlaneWorkflowCall, []Guard{sdkHeaders}
		t.open(r, sdk, Guard{"workflowStepTokenBeforePath", s.workflowStepTokenBeforePath})
		// The token is compared with the run of the path, so it is read where the path names one.
		sdk.plane, sdk.late = PlaneRun, nil
		t.open(r, sdk, Guard{"runTokenAuth", s.runTokenAuth}, sdkHeaders, projectLimit)
	})
}

// open adds a plane to the router r of the level, with the middleware of the plane.
func (t *Table) open(r chi.Router, l level, guards ...Guard) {
	if permission := doorPermission(l.plane); l.plane == PlaneInstance {
		// The first guard of the plane is the check.
		l.permitted = true
	} else if permission.set() {
		guards = append(guards, permission.step(t.server))
		l.permitted = true
	}
	if prefix := l.plane.prefix(); prefix != "" {
		l.home = prefix
		t.route(r, l, guards...)
		return
	}
	l.chain = slices.Concat(l.chain, guards)
	r.Group(func(r chi.Router) {
		use(r, guards)
		t.fill(r, l)
	})
}

// route adds the home of a level to the router, with the middleware that every request under it passes.
func (t *Table) route(r chi.Router, l level, guards ...Guard) {
	pattern := strings.TrimPrefix(l.home, l.base)
	l.base, l.chain = l.home, slices.Concat(l.chain, guards)
	r.Route(pattern, func(r chi.Router) {
		use(r, guards)
		t.fill(r, l)
	})
}

// fill adds the operations and the sections whose home the level is.
func (t *Table) fill(r chi.Router, l level) {
	for _, op := range t.ops {
		if op.plane != l.plane || t.home(op.plane, op.path, false) != l.home {
			continue
		}
		own := t.ownGuards(op, l)
		op.chain = slices.Concat(guardNames(l.chain), []string{"requireUUIDPath"}, guardNames(own))
		path := strings.TrimPrefix(op.path, l.base)
		if path == "" {
			path = "/"
		}
		r.With(wraps(own)...).Method(op.method, path, refuseNULInURL(op.handler))
	}
	for _, section := range t.sections {
		if section.Plane != l.plane || section.Prefix == l.home || t.home(section.Plane, section.Prefix, true) != l.home {
			continue
		}
		below := l
		var guards []Guard
		if section.NeedsProject {
			guards = append(guards, t.needsProject())
		}
		guards = append(guards, section.Guards...)
		if section.Permission.set() {
			guards = append(guards, section.Permission.step(t.server))
			below.permitted = true
		}
		below.home = section.Prefix
		t.route(r, below, guards...)
	}
}

// ownGuards is what runs for one operation, after the ids of its path are checked.
func (t *Table) ownGuards(op *operation, l level) []Guard {
	guards := slices.Clone(l.late)
	if op.deprecated != nil {
		guards = append(guards, op.deprecated.step())
	}
	if op.needsProject {
		guards = append(guards, t.needsProject())
	}
	if !l.permitted && op.permission.guard != nil {
		guards = append(guards, op.permission.step(t.server))
	}
	if op.idempotent {
		guards = append(guards, Guard{"idempotencyMiddleware", t.server.replaysAnswers(op.keepsOwnKey)})
	}
	if limit, ok := op.limit.step(t.server, t.limits); ok {
		guards = append(guards, limit)
	}
	return guards
}

func (t *Table) needsProject() Guard {
	return Guard{"requireProjectContext", t.server.requireProjectContext}
}

// home is the prefix of the innermost section that a path of the plane is in, or else of the plane itself. The
// home of a section is the one around it, so its own prefix does not count.
func (t *Table) home(plane Plane, path string, isSection bool) string {
	home := plane.prefix()
	for _, section := range t.sections {
		if section.Plane != plane || len(section.Prefix) <= len(home) {
			continue
		}
		rest, under := strings.CutPrefix(path, section.Prefix)
		if under && (strings.HasPrefix(rest, "/") || rest == "" && !isSection) {
			home = section.Prefix
		}
	}
	return home
}

func (p Permission) step(s *Server) Guard { return Guard{p.String(), p.guard(s)} }

func use(r chi.Router, guards []Guard) { r.Use(wraps(guards)...) }

func wraps(guards []Guard) []func(http.Handler) http.Handler {
	wraps := make([]func(http.Handler) http.Handler, len(guards))
	for i, guard := range guards {
		wraps[i] = guard.Wrap
	}
	return wraps
}

func guardNames(guards []Guard) []string {
	names := make([]string, len(guards))
	for i, guard := range guards {
		names[i] = guard.Name
	}
	return names
}

// routeLimits makes the limits of routes from the config.
type routeLimits struct {
	// address counts a request of a client address that has not signed in, in one bucket for all routes.
	address func(http.Handler) http.Handler
	// presentsCredential says the limit of the address leaves the request to its sign-in.
	presentsCredential func(*http.Request) bool
	// perCaller admits a number of requests of one API key, one person with a session, or else one client address, in
	// a window. Each call counts on its own.
	perCaller            func(requests int, window time.Duration) func(http.Handler) http.Handler
	triggerRequests      int
	triggerWindow        time.Duration
	trigger, bulkTrigger func(http.Handler) http.Handler
}

// countAddress counts the requests that carry no credential, in the bucket of their address.
func (l *routeLimits) countAddress(next http.Handler) http.Handler {
	limited := l.address(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isOperationalHealthPath(r.URL.Path) || l.presentsCredential(r) {
			next.ServeHTTP(w, r)
			return
		}
		limited.ServeHTTP(w, r)
	})
}

// countOpenRoute counts the requests to a route that nobody signs in to and that countAddress let past because they
// carry a credential. It means nothing there, so writing one in a request must not lift the limit.
func (l *routeLimits) countOpenRoute(next http.Handler) http.Handler {
	limited := l.address(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isOperationalHealthPath(r.URL.Path) && l.presentsCredential(r) {
			limited.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func unlimited(next http.Handler) http.Handler { return next }

// newRouteLimits reads the limits. The fixed limits of routes apply when the limit of an address or the one for
// triggers is configured, so that a deployment always has them and a test can turn all of them off. The limits of
// triggers apply only when an operator sets one: a project is not throttled by a built-in number (REST-107).
func newRouteLimits(s *Server) *routeLimits {
	limits := &routeLimits{
		address: unlimited, trigger: unlimited, bulkTrigger: unlimited,
		presentsCredential: func(r *http.Request) bool { return presentsCredential(s, r) },
		triggerRequests:    s.config.TriggerRateLimitRequests, triggerWindow: s.config.TriggerRateLimitWindow,
	}
	if limits.triggerWindow <= 0 {
		limits.triggerWindow = time.Minute
	}
	if s.config.RateLimitRequests > 0 {
		limits.address = limitRequests(s.config.RateLimitRequests, s.config.RateLimitWindow, s.rateLimitKeyByCaller)
	}
	enabled := s.config.RateLimitRequests > 0 || s.config.TriggerRateLimitRequests > 0
	// The multiplier is 1 in every deployment; config.Load refuses a larger value outside development and test,
	// where a suite that shares one address needs the room.
	multiplier := max(s.config.RouteRateLimitMultiplier, 1)
	limits.perCaller = func(requests int, window time.Duration) func(http.Handler) http.Handler {
		if !enabled || requests <= 0 {
			return unlimited
		}
		return limitRequests(requests*multiplier, window, s.rateLimitKeyByCaller)
	}
	if limits.triggerRequests > 0 {
		limits.trigger = limits.perCaller(limits.triggerRequests, limits.triggerWindow)
		limits.bulkTrigger = limits.perCaller(bulkTriggerRateLimit, time.Minute)
	}
	return limits
}
