// Package workflows holds code-first workflows: their registration by a deploy and the trigger
// that creates their runs. The call of a run, its journal and its outcomes are in other files of
// this package.
package workflows

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// Error is a refusal with a code of the protocol's errors.json. Message never holds a value the
// caller sent.
type Error struct {
	Code    string
	Status  int
	Field   string
	Message string
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// RejectionReason is the code of a refusal, for the outcome of an event that asked for the run. final is false for an
// error of the server, after which the same trigger may be accepted.
func (e *Error) RejectionReason() (reason string, final bool) {
	return e.Code, e.Status < http.StatusInternalServerError
}

// The codes only a registration or a trigger answers. The codes it shares with the step routes
// (CodeBadRequest, CodeForbidden, CodeNotFound, CodeTooLarge, CodeInternal and the protocol
// version codes) are in journal_errors.go.
const (
	CodeConflict            = "conflict"
	CodeCodeVersionConflict = "code_version_conflict"
	CodeURLNotAllowed       = "url_not_allowed"
)

func badRequest(field, message string) *Error {
	return &Error{Code: CodeBadRequest, Status: http.StatusBadRequest, Field: field, Message: message}
}

// Config is what the service needs.
type Config struct {
	Store *store.Queries
	// CheckURL is the SSRF guard of internal/httputil: an endpoint address must pass it at
	// registration, as at every call. Required.
	CheckURL func(ctx context.Context, rawURL string) error
	// CheckProtocol accepts or refuses the protocol version of a registration, and returns the
	// notice for the previous version. Nil accepts domain.WorkflowProtocolVersion only.
	CheckProtocol func(stated string) (notice string, err error)
	// RunCreated runs in the transaction of a trigger after the run is written: it sends the
	// ready event. Nil writes the run only.
	RunCreated store.WorkflowRunCreated
	// DescribeClient makes the describe call of a sync. Nil is the guarded client of dispatch, which lets
	// AllowPrivateEndpoints decide whether a private address may be dialed. A client given here must guard its
	// dials itself.
	DescribeClient        *http.Client
	AllowPrivateEndpoints bool
	// Now is the clock of the signature of a describe call. Nil is time.Now.
	Now func() time.Time
}

// Service registers workflows and triggers their runs.
type Service struct {
	store         *store.Queries
	checkURL      func(ctx context.Context, rawURL string) error
	checkProtocol func(stated string) (string, error)
	runCreated    store.WorkflowRunCreated
	// describeClient makes the describe calls of syncs.
	describeClient *http.Client
	now            func() time.Time
	// schemas keeps the input schemas of code versions compiled for the check of a trigger.
	schemas *domain.WorkflowInputSchemas
}

// New returns the service.
func New(cfg Config) (*Service, error) {
	if cfg.Store == nil {
		return nil, errors.New("workflows: a store is required")
	}
	if cfg.CheckURL == nil {
		return nil, errors.New("workflows: an SSRF guard is required")
	}
	checkProtocol := cfg.CheckProtocol
	if checkProtocol == nil {
		checkProtocol = onlyCurrentProtocol
	}
	describeClient := cfg.DescribeClient
	if describeClient == nil {
		describeClient = newDescribeClient(cfg.AllowPrivateEndpoints)
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		store: cfg.Store, checkURL: cfg.CheckURL, checkProtocol: checkProtocol, runCreated: cfg.RunCreated,
		describeClient: describeClient, now: now, schemas: domain.NewWorkflowInputSchemas(0),
	}, nil
}

func onlyCurrentProtocol(stated string) (string, error) {
	if stated != domain.WorkflowProtocolVersion {
		return "", &Error{
			Code: CodeUpgradeRequired, Status: http.StatusBadRequest, Field: "protocol",
			Message: "this server speaks workflow protocol " + domain.WorkflowProtocolVersion,
		}
	}
	return "", nil
}

// RegisterRequest is POST /v1/workflows/register, as register-request.json has it.
type RegisterRequest struct {
	Protocol    string
	CodeVersion string
	SDKName     string
	SDKVersion  string
	URL         string
	// SigningSecret is empty when the caller names none: a new endpoint then gets one from Strait.
	SigningSecret string
	Activate      bool
	Workflows     []domain.WorkflowDefinitionInput
	// MayChangeTargets is true when the caller may also write secrets: only then may it change the
	// address or the secret of an endpoint or a workflow that exists.
	MayChangeTargets bool
}

// RegisterReply is the answer, as register-reply.json has it.
type RegisterReply struct {
	Protocol string
	Notice   string
	// SigningSecret is set only when Strait made the secret, in the one answer that has it.
	SigningSecret string
	Workflows     []RegisteredWorkflow
}

// RegisteredWorkflow is one entry of the answer, in the order of the request.
type RegisteredWorkflow struct {
	Slug       string
	WorkflowID string
	// Status is created for a new code version, and unchanged for a known one.
	Status  string
	Current bool
	// Changed reports that a known code version was made current again or now runs at another address.
	Changed bool
	// VersionGone is the policy of the workflow after the registration.
	VersionGone domain.VersionGonePolicy
}

// Register stores the workflows of one build at one endpoint: all of them, or none and an *Error.
func (s *Service) Register(ctx context.Context, scope store.TenantScope, req *RegisterRequest) (*RegisterReply, error) {
	notice, err := s.checkProtocol(req.Protocol)
	if err != nil {
		return nil, err
	}
	reg, err := newRegistration(req)
	if err != nil {
		return nil, err
	}
	if err := s.checkURL(ctx, req.URL); err != nil {
		return nil, &Error{
			Code: CodeURLNotAllowed, Status: http.StatusUnprocessableEntity, Field: fieldURL,
			Message: "the url is not one Strait may call",
		}
	}
	if req.SigningSecret == "" {
		if reg.FreshSecret, err = newSigningSecret(); err != nil {
			return nil, err
		}
		defer reg.FreshSecret.Destroy()
	}
	out, err := s.store.RegisterWorkflows(ctx, scope, reg)
	if err != nil {
		return nil, registrationError(err, req.Workflows)
	}
	reply := &RegisterReply{Protocol: domain.WorkflowProtocolVersion, Notice: notice, Workflows: replyEntries(out.Workflows)}
	if out.FreshSecretUsed {
		reply.SigningSecret = string(reg.FreshSecret.Reveal())
	}
	return reply, nil
}

// newRegistration checks a request and builds what the store writes.
func newRegistration(req *RegisterRequest) (*store.WorkflowRegistration, error) {
	if err := checkRegistrationFields(req); err != nil {
		return nil, err
	}
	definitions, err := checkDefinitions(req.Workflows)
	if err != nil {
		return nil, err
	}
	reg := &store.WorkflowRegistration{
		CodeVersion: req.CodeVersion, Protocol: req.Protocol, SDKName: req.SDKName, SDKVersion: req.SDKVersion,
		Activate: req.Activate, URL: req.URL, MayChangeTargets: req.MayChangeTargets, Workflows: definitions,
	}
	if req.SigningSecret != "" {
		reg.SigningSecret = crypto.NewSecretString(req.SigningSecret)
	}
	return reg, nil
}

// checkRegistrationFields checks the fields of a registration around its workflows.
func checkRegistrationFields(req *RegisterRequest) error {
	if !domain.ValidCodeVersion(req.CodeVersion) {
		return badRequest("code_version", "must be 1 to 128 characters of letters, digits and ._:+/@-, starting with a letter or digit")
	}
	if len(req.SDKName) > maxSDKField || len(req.SDKVersion) > maxSDKField || !utf8.ValidString(req.SDKName) || !utf8.ValidString(req.SDKVersion) {
		return badRequest("sdk", "name and version are at most 64 bytes of UTF-8")
	}
	lower := strings.ToLower(req.URL)
	if len(req.URL) > domain.MaxWorkflowURLSize || (!strings.HasPrefix(lower, "https://") && !strings.HasPrefix(lower, "http://")) {
		return badRequest(fieldURL, "must be an http or https address of at most 2048 bytes")
	}
	if n := len(req.SigningSecret); n > 0 && (n < domain.MinWorkflowSigningSecretBytes || n > domain.MaxWorkflowSigningSecretBytes) {
		return badRequest("signing_secret", "must be 32 to 4096 bytes")
	}
	return nil
}

// maxSDKField is the longest SDK name or version.
const maxSDKField = 64

// checkDefinitions checks the workflows of a registration, from a request or a worker: 1 to 100,
// each slug once.
func checkDefinitions(inputs []domain.WorkflowDefinitionInput) ([]store.RegisteredDefinition, error) {
	if len(inputs) == 0 || len(inputs) > domain.MaxWorkflowsPerRegistration {
		return nil, badRequest("workflows", "must hold 1 to "+strconv.Itoa(domain.MaxWorkflowsPerRegistration)+" workflows")
	}
	seen := make(map[string]struct{}, len(inputs))
	definitions := make([]store.RegisteredDefinition, len(inputs))
	for i := range inputs {
		field := "workflows[" + strconv.Itoa(i) + "]"
		def, err := domain.NewWorkflowDefinition(field, &inputs[i])
		if err != nil {
			return nil, fieldRefusal(err)
		}
		if _, ok := seen[inputs[i].Slug]; ok {
			return nil, badRequest(field+".slug", "is listed twice")
		}
		seen[inputs[i].Slug] = struct{}{}
		definitions[i] = store.RegisteredDefinition{
			Slug: inputs[i].Slug, Definition: def, Hash: def.Hash(), VersionGone: inputs[i].VersionGone,
		}
	}
	return definitions, nil
}

func fieldRefusal(err error) error {
	if fieldErr, ok := errors.AsType[*domain.WorkflowFieldError](err); ok {
		return badRequest(fieldErr.Field, fieldErr.Reason)
	}
	return badRequest("", err.Error())
}

// signingSecretBytes is the entropy of a secret Strait makes: 256 bits.
const signingSecretBytes = 32

func newSigningSecret() (crypto.Secret, error) {
	raw := make([]byte, signingSecretBytes)
	if _, err := rand.Read(raw); err != nil {
		return crypto.Secret{}, fmt.Errorf("make a signing secret: %w", err)
	}
	defer clear(raw)
	return crypto.NewSecretString("whsec_" + base64.RawURLEncoding.EncodeToString(raw)), nil
}

// registrationError turns a refusal of the store into the code the protocol names.
func registrationError(err error, workflows []domain.WorkflowDefinitionInput) error {
	refused, _ := errors.AsType[*store.WorkflowRefusedError](err)
	field := ""
	if refused != nil {
		field = "workflows"
	}
	switch {
	case refused != nil && errors.Is(err, store.ErrWorkflowSlug):
		at := slices.IndexFunc(workflows, func(w domain.WorkflowDefinitionInput) bool { return w.Slug == refused.Slug })
		return badRequest("workflows["+strconv.Itoa(at)+"].slug", domain.ErrSlugCharacters.Error())
	case errors.Is(err, store.ErrCodeVersionConflict):
		return &Error{
			Code: CodeCodeVersionConflict, Status: http.StatusConflict, Field: field,
			Message: "this code version is registered with another definition; register the build under a new code version",
		}
	case errors.Is(err, store.ErrWorkflowTargetLocked):
		return &Error{
			Code: CodeForbidden, Status: http.StatusForbidden, Field: fieldURL,
			Message: "changing the address or the secret of a workflow endpoint also needs secrets:write",
		}
	case errors.Is(err, store.ErrProjectDeleted):
		return &Error{Code: CodeNotFound, Status: http.StatusNotFound, Message: "project not found"}
	}
	return fmt.Errorf("register workflows: %w", err)
}

func replyEntries(workflows []store.RegisteredWorkflow) []RegisteredWorkflow {
	entries := make([]RegisteredWorkflow, len(workflows))
	for i, w := range workflows {
		status := "unchanged"
		if w.Created {
			status = "created"
		}
		entries[i] = RegisteredWorkflow{
			Slug: w.Slug, WorkflowID: w.WorkflowID, Status: status, Current: w.Current, VersionGone: w.VersionGone,
			Changed: !w.Created && (w.Activated || w.Moved),
		}
	}
	return entries
}
