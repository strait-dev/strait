package domain

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// IDPrefix is the type tag of a public id, such as "run" in "run_01h...". The
// database stores the bare UUIDv7; the prefix exists only in the public form.
type IDPrefix string

// The declared prefixes, one per table whose rows have a public id.
const (
	IDPrefixOrganization         IDPrefix = "org"
	IDPrefixProject              IDPrefix = "prj"
	IDPrefixEnvironment          IDPrefix = "env"
	IDPrefixSecret               IDPrefix = "sec"
	IDPrefixConnection           IDPrefix = "conn"
	IDPrefixAPIKey               IDPrefix = "key"
	IDPrefixRole                 IDPrefix = "role"
	IDPrefixRoleAssignment       IDPrefix = "asg"
	IDPrefixOIDCClaimMapping     IDPrefix = "oidc"
	IDPrefixResourceGrant        IDPrefix = "grant"
	IDPrefixTagPolicy            IDPrefix = "tpol"
	IDPrefixSupportGrant         IDPrefix = "sgr"
	IDPrefixCostBudget           IDPrefix = "bdg"
	IDPrefixOutboxEvent          IDPrefix = "evt"
	IDPrefixWebhookSubscription  IDPrefix = "whsub"
	IDPrefixWebhookDelivery      IDPrefix = "whd"
	IDPrefixWebhookURLReview     IDPrefix = "whr"
	IDPrefixNotificationChannel  IDPrefix = "nch"
	IDPrefixNotificationDelivery IDPrefix = "ndl"
	IDPrefixLogDrain             IDPrefix = "drain"
	IDPrefixSLO                  IDPrefix = "slo"
	IDPrefixSLOEvaluation        IDPrefix = "sloe"
	IDPrefixDeployment           IDPrefix = "dep"
	IDPrefixJob                  IDPrefix = "job"
	IDPrefixJobVersion           IDPrefix = "jobv"
	IDPrefixJobGroup             IDPrefix = "jgrp"
	IDPrefixJobDependency        IDPrefix = "jdep"
	IDPrefixRun                  IDPrefix = "run"
	IDPrefixRunAttempt           IDPrefix = "att"
	IDPrefixRunEvent             IDPrefix = "revt"
	IDPrefixRunOutput            IDPrefix = "out"
	IDPrefixBatchOperation       IDPrefix = "batch"
	IDPrefixCanary               IDPrefix = "cnr"
	IDPrefixJobMemory            IDPrefix = "mem"
	IDPrefixWorker               IDPrefix = "wrk"
	IDPrefixSchedule             IDPrefix = "sched"
	IDPrefixEventSource          IDPrefix = "esrc"
	IDPrefixInboundEvent         IDPrefix = "inb"
	IDPrefixEventTrigger         IDPrefix = "evtr"
	IDPrefixRunWait              IDPrefix = "wait"
	IDPrefixPipeline             IDPrefix = "pipe"
	IDPrefixPipelineVersion      IDPrefix = "pipev"
	IDPrefixPipelineStepRun      IDPrefix = "pstep"
	IDPrefixPipelineStepDecision IDPrefix = "pdec"
	IDPrefixPipelineSimulation   IDPrefix = "psim"
	IDPrefixWorkflow             IDPrefix = "wf"
	IDPrefixWorkflowVersion      IDPrefix = "wfv"
	IDPrefixWorkflowEndpoint     IDPrefix = "wfe"
	IDPrefixWorkflowStep         IDPrefix = "wfstep"
	IDPrefixWorkflowWait         IDPrefix = "wfwait"
	IDPrefixTool                 IDPrefix = "tool"
	IDPrefixAction               IDPrefix = "act"
	IDPrefixActionAttempt        IDPrefix = "actatt"
	IDPrefixActionDecision       IDPrefix = "actdec"
	IDPrefixRule                 IDPrefix = "rule"
	IDPrefixRuleVersion          IDPrefix = "rulev"
	IDPrefixApproval             IDPrefix = "apr"
	IDPrefixApprovalDecision     IDPrefix = "aprd"
	IDPrefixApprovalRoute        IDPrefix = "aprr"
	IDPrefixRecordEntry          IDPrefix = "rec"
	IDPrefixReceipt              IDPrefix = "rcpt"
	IDPrefixRecordSigningKey     IDPrefix = "rsk"
	IDPrefixRecordCheckpoint     IDPrefix = "rckp"
	IDPrefixRecordLegalHold      IDPrefix = "hold"
	IDPrefixAuditDeadLetter      IDPrefix = "adl"
	IDPrefixPipelineDeadLetter   IDPrefix = "pdl"
	IDPrefixRunValue             IDPrefix = "val"
	IDPrefixRunCheckpoint        IDPrefix = "ckpt"
	IDPrefixRunResourceSnapshot  IDPrefix = "rsnap"
	IDPrefixPipelineStep         IDPrefix = "pnode"
	IDPrefixPipelinePolicy       IDPrefix = "ppol"
	IDPrefixWorkerTask           IDPrefix = "wtask"
)

type idTablePrefix struct {
	table  string
	prefix IDPrefix
}

// idPrefixTable is built at package load, so a duplicate or malformed entry
// stops the process before any id is read.
//
//nolint:goconst // A table of table names.
var idPrefixTable = mustIDPrefixTable([]idTablePrefix{
	{table: "organizations", prefix: IDPrefixOrganization},
	{table: "projects", prefix: IDPrefixProject},
	{table: "environments", prefix: IDPrefixEnvironment},
	{table: "secrets", prefix: IDPrefixSecret},
	{table: "connections", prefix: IDPrefixConnection},
	{table: "api_keys", prefix: IDPrefixAPIKey},
	{table: "roles", prefix: IDPrefixRole},
	{table: "role_assignments", prefix: IDPrefixRoleAssignment},
	{table: "oidc_claim_mappings", prefix: IDPrefixOIDCClaimMapping},
	{table: "resource_grants", prefix: IDPrefixResourceGrant},
	{table: "tag_policies", prefix: IDPrefixTagPolicy},
	{table: "support_grants", prefix: IDPrefixSupportGrant},
	{table: "cost_budgets", prefix: IDPrefixCostBudget},
	{table: "event_outbox", prefix: IDPrefixOutboxEvent},
	{table: "webhook_subscriptions", prefix: IDPrefixWebhookSubscription},
	{table: "webhook_deliveries", prefix: IDPrefixWebhookDelivery},
	{table: "webhook_url_reviews", prefix: IDPrefixWebhookURLReview},
	{table: "notification_channels", prefix: IDPrefixNotificationChannel},
	{table: "notification_deliveries", prefix: IDPrefixNotificationDelivery},
	{table: "log_drains", prefix: IDPrefixLogDrain},
	{table: "slos", prefix: IDPrefixSLO},
	{table: "slo_evaluations", prefix: IDPrefixSLOEvaluation},
	{table: "deployments", prefix: IDPrefixDeployment},
	{table: "jobs", prefix: IDPrefixJob},
	{table: "job_versions", prefix: IDPrefixJobVersion},
	{table: "job_groups", prefix: IDPrefixJobGroup},
	{table: "job_dependencies", prefix: IDPrefixJobDependency},
	{table: "runs", prefix: IDPrefixRun},
	{table: "run_attempts", prefix: IDPrefixRunAttempt},
	{table: "run_events", prefix: IDPrefixRunEvent},
	{table: "run_outputs", prefix: IDPrefixRunOutput},
	{table: "batch_operations", prefix: IDPrefixBatchOperation},
	{table: "canaries", prefix: IDPrefixCanary},
	{table: "job_memory", prefix: IDPrefixJobMemory},
	{table: "workers", prefix: IDPrefixWorker},
	{table: "schedules", prefix: IDPrefixSchedule},
	{table: "event_sources", prefix: IDPrefixEventSource},
	{table: "events", prefix: IDPrefixInboundEvent},
	{table: "event_subscriptions", prefix: IDPrefixEventTrigger},
	{table: "run_waits", prefix: IDPrefixRunWait},
	{table: "pipelines", prefix: IDPrefixPipeline},
	{table: "pipeline_versions", prefix: IDPrefixPipelineVersion},
	{table: "pipeline_step_runs", prefix: IDPrefixPipelineStepRun},
	{table: "pipeline_step_decisions", prefix: IDPrefixPipelineStepDecision},
	{table: "pipeline_simulations", prefix: IDPrefixPipelineSimulation},
	{table: "workflows", prefix: IDPrefixWorkflow},
	{table: "workflow_versions", prefix: IDPrefixWorkflowVersion},
	{table: "workflow_endpoints", prefix: IDPrefixWorkflowEndpoint},
	{table: "workflow_steps", prefix: IDPrefixWorkflowStep},
	{table: "workflow_run_waits", prefix: IDPrefixWorkflowWait},
	{table: "tools", prefix: IDPrefixTool},
	{table: "actions", prefix: IDPrefixAction},
	{table: "action_attempts", prefix: IDPrefixActionAttempt},
	{table: "action_decisions", prefix: IDPrefixActionDecision},
	{table: "rules", prefix: IDPrefixRule},
	{table: "rule_versions", prefix: IDPrefixRuleVersion},
	{table: "approvals", prefix: IDPrefixApproval},
	{table: "approval_decisions", prefix: IDPrefixApprovalDecision},
	{table: "approval_routes", prefix: IDPrefixApprovalRoute},
	{table: "record_entries", prefix: IDPrefixRecordEntry},
	{table: "receipts", prefix: IDPrefixReceipt},
	{table: "record_signing_keys", prefix: IDPrefixRecordSigningKey},
	{table: "record_checkpoints", prefix: IDPrefixRecordCheckpoint},
	{table: "record_legal_holds", prefix: IDPrefixRecordLegalHold},
	{table: "audit_events_deadletter", prefix: IDPrefixAuditDeadLetter},
	{table: "pipeline_dead_letters", prefix: IDPrefixPipelineDeadLetter},
	{table: "big_values", prefix: IDPrefixRunValue},
	{table: "run_checkpoints", prefix: IDPrefixRunCheckpoint},
	{table: "run_resource_snapshots", prefix: IDPrefixRunResourceSnapshot},
	{table: "pipeline_steps", prefix: IDPrefixPipelineStep},
	{table: "pipeline_policies", prefix: IDPrefixPipelinePolicy},
	{table: "worker_tasks", prefix: IDPrefixWorkerTask},
})

const (
	// idAlphabet is the TypeID base32 alphabet: Crockford's, in lower case.
	idAlphabet     = "0123456789abcdefghjkmnpqrstvwxyz"
	idSuffixLength = 26
	// Each suffix character carries five bits.
	idCharBits     = 5
	idPrefixMaxLen = 63
	idSeparator    = '_'
)

func mustIDPrefixTable(entries []idTablePrefix) []idTablePrefix {
	if err := checkIDPrefixTable(entries); err != nil {
		panic(err)
	}
	return entries
}

func checkIDPrefixTable(entries []idTablePrefix) error {
	tables := make(map[string]bool, len(entries))
	prefixes := make(map[IDPrefix]string, len(entries))
	for _, entry := range entries {
		if entry.table == "" {
			return fmt.Errorf("id prefix table: prefix %q has no table", entry.prefix)
		}
		if tables[entry.table] {
			return fmt.Errorf("id prefix table: table %q is listed twice", entry.table)
		}
		tables[entry.table] = true
		if !wellFormedIDPrefix(string(entry.prefix)) {
			return fmt.Errorf("id prefix table: table %q has the malformed prefix %q", entry.table, entry.prefix)
		}
		if other, taken := prefixes[entry.prefix]; taken {
			return fmt.Errorf("id prefix table: tables %q and %q share the prefix %q", other, entry.table, entry.prefix)
		}
		prefixes[entry.prefix] = entry.table
	}
	return nil
}

// wellFormedIDPrefix applies the TypeID prefix grammar: 1 to 63 characters of
// a to z, with underscores only between letters.
func wellFormedIDPrefix(prefix string) bool {
	if prefix == "" || len(prefix) > idPrefixMaxLen {
		return false
	}
	if prefix[0] == idSeparator || prefix[len(prefix)-1] == idSeparator {
		return false
	}
	return onlyIDPrefixBytes(prefix)
}

func onlyIDPrefixBytes(prefix string) bool {
	for i := range len(prefix) {
		if c := prefix[i]; c != idSeparator && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

// IDPrefixes returns every declared prefix.
func IDPrefixes() []IDPrefix {
	prefixes := make([]IDPrefix, len(idPrefixTable))
	for i, entry := range idPrefixTable {
		prefixes[i] = entry.prefix
	}
	return prefixes
}

// Table returns the table whose ids carry the prefix, or "" for a prefix that
// is not declared.
func (p IDPrefix) Table() string { return idPrefixTables[p] }

// idPrefixTables is idPrefixTable by prefix. Every public id that is written or read looks its prefix up here.
var idPrefixTables = func() map[IDPrefix]string {
	tables := make(map[IDPrefix]string, len(idPrefixTable))
	for _, entry := range idPrefixTable {
		tables[entry.prefix] = entry.table
	}
	return tables
}()

// PublicEventID is the public form of an outbox event's id, as receivers get it, or "" for an id that has none.
func PublicEventID(eventID string) string {
	id, err := uuid.Parse(eventID)
	if err != nil {
		return ""
	}
	public, err := EncodeID(IDPrefixOutboxEvent, id)
	if err != nil {
		return ""
	}
	return public
}

func (p IDPrefix) declared() bool { return p.Table() != "" }

// IDErrorReason says which check an id failed.
type IDErrorReason string

// The checks. ParseID applies them in a fixed order (missing prefix, prefix
// characters, wrong prefix, empty suffix, length, suffix characters, overflow,
// version), so an input with two faults always reports the same one.
// IDUnknownPrefix is for a prefix that is not declared at all.
const (
	IDMissingPrefix IDErrorReason = "missing_prefix"
	IDBadCharacter  IDErrorReason = "bad_character"
	IDWrongPrefix   IDErrorReason = "wrong_prefix"
	IDUnknownPrefix IDErrorReason = "unknown_prefix"
	IDEmptySuffix   IDErrorReason = "empty_suffix"
	IDBadLength     IDErrorReason = "bad_length"
	IDOverflow      IDErrorReason = "overflow"
	IDBadVersion    IDErrorReason = "bad_version"
)

// EncodeID renders id in its public form: the prefix, an underscore, and 26
// base32 characters. It refuses what DecodeID would refuse, so Strait never
// hands out an id it cannot read back.
func EncodeID(prefix IDPrefix, id uuid.UUID) (string, error) {
	if !prefix.declared() {
		return "", &InvalidIDError{Reason: IDUnknownPrefix}
	}
	if !acceptedUUID(prefix, id) {
		return "", &InvalidIDError{Reason: IDBadVersion, Expected: prefix}
	}

	var out strings.Builder
	out.Grow(len(prefix) + 1 + idSuffixLength)
	out.WriteString(string(prefix))
	out.WriteByte(idSeparator)

	hi := binary.BigEndian.Uint64(id[:8])
	lo := binary.BigEndian.Uint64(id[8:])
	// 26 characters hold 130 bits, so the first carries only the top 3 of 128.
	for shift := idCharBits * (idSuffixLength - 1); shift >= 0; shift -= idCharBits {
		out.WriteByte(idAlphabet[bits128(hi, lo, shift)&0x1f])
	}
	return out.String(), nil
}

// bits128 returns the low bits of the 128-bit value hi:lo shifted right.
func bits128(hi, lo uint64, shift int) uint64 {
	if shift >= 64 {
		return hi >> (shift - 64)
	}
	if shift == 0 {
		return lo
	}
	return lo>>shift | hi<<(64-shift)
}

// ParseID reads a public id that must carry the expected prefix. Input is
// matched as written: one id has exactly one spelling, so upper case is
// rejected rather than folded.
func ParseID(expected IDPrefix, input string) (uuid.UUID, error) {
	if !expected.declared() {
		return uuid.Nil, &InvalidIDError{Reason: IDUnknownPrefix}
	}
	prefix, suffix, err := splitID(expected, input)
	if err != nil {
		return uuid.Nil, err
	}
	if prefix != expected {
		return uuid.Nil, &InvalidIDError{Reason: IDWrongPrefix, Expected: expected}
	}
	return decodeIDSuffix(expected, suffix)
}

// DecodeID reads a public id of any declared kind.
func DecodeID(input string) (IDPrefix, uuid.UUID, error) {
	prefix, suffix, err := splitID("", input)
	if err != nil {
		return "", uuid.Nil, err
	}
	if !prefix.declared() {
		return "", uuid.Nil, &InvalidIDError{Reason: IDUnknownPrefix}
	}
	id, err := decodeIDSuffix(prefix, suffix)
	if err != nil {
		return "", uuid.Nil, err
	}
	return prefix, id, nil
}

// splitID cuts at the last underscore, because a prefix may hold underscores
// and a suffix may not.
func splitID(expected IDPrefix, input string) (IDPrefix, string, error) {
	cut := strings.LastIndexByte(input, idSeparator)
	if cut <= 0 {
		return "", "", &InvalidIDError{Reason: IDMissingPrefix, Expected: expected}
	}
	prefix := input[:cut]
	if !onlyIDPrefixBytes(prefix) {
		return "", "", &InvalidIDError{Reason: IDBadCharacter, Expected: expected}
	}
	return IDPrefix(prefix), input[cut+1:], nil
}

func decodeIDSuffix(prefix IDPrefix, suffix string) (uuid.UUID, error) {
	fail := func(reason IDErrorReason) (uuid.UUID, error) {
		return uuid.Nil, &InvalidIDError{Reason: reason, Expected: prefix}
	}
	switch {
	case suffix == "":
		return fail(IDEmptySuffix)
	case len(suffix) != idSuffixLength:
		return fail(IDBadLength)
	}

	var hi, lo uint64
	for i := range len(suffix) {
		value := strings.IndexByte(idAlphabet, suffix[i])
		if value < 0 {
			return fail(IDBadCharacter)
		}
		hi = hi<<idCharBits | lo>>(64-idCharBits)
		lo = lo<<idCharBits | uint64(value)
	}
	// A first character above 7 would need more than 128 bits.
	if suffix[0] > '7' {
		return fail(IDOverflow)
	}

	var id uuid.UUID
	binary.BigEndian.PutUint64(id[:8], hi)
	binary.BigEndian.PutUint64(id[8:], lo)
	if !acceptedUUID(prefix, id) {
		return fail(IDBadVersion)
	}
	return id, nil
}

// acceptedUUID admits version 7 and the nil UUID. The nil UUID is structurally
// valid and no row ever has it, so a lookup of it finds nothing. The review of a
// webhook URL has no row: its id is made from the project and the URL, and is
// version 8.
func acceptedUUID(prefix IDPrefix, id uuid.UUID) bool {
	const (
		rowVersion       = 7
		urlReviewVersion = 8
	)
	if id == uuid.Nil {
		return true
	}
	known := id.Version() == rowVersion || prefix == IDPrefixWebhookURLReview && id.Version() == urlReviewVersion
	return known && id.Variant() == uuid.RFC4122
}

// IDGenerator makes UUIDv7 values that increase within one process, even when
// many are made in one millisecond or the wall clock steps back. It is safe for
// concurrent use.
type IDGenerator struct {
	now func() time.Time

	mu      sync.Mutex
	entropy [1024]byte
	pos     int
	ms      uint64
	// hi and lo hold the 74 bits after the timestamp: 10 bits in hi, 64 in lo.
	hi uint64
	lo uint64
}

// NewIDGenerator returns a generator that reads the time from now.
func NewIDGenerator(now func() time.Time) *IDGenerator {
	return &IDGenerator{now: now}
}

var defaultIDGenerator = NewIDGenerator(time.Now)

// NewID returns a new UUIDv7 from the process-wide generator.
func NewID() uuid.UUID { return defaultIDGenerator.New() }

// NewIDString returns a new UUIDv7 from the process-wide generator in its
// lower-case text form, formatting it in one allocation.
func NewIDString() string { return defaultIDGenerator.NewString() }

const (
	idMaxMillis = 1<<48 - 1
	idHiMask    = 1<<10 - 1
)

// New returns the next id. Within one millisecond, and while the clock is
// behind the last id, the random part is advanced by a random step (RFC 9562,
// monotonic random), so the timestamp stays the real one for any realistic
// burst.
func (g *IDGenerator) New() uuid.UUID {
	g.mu.Lock()
	defer g.mu.Unlock()

	entropy := g.takeEntropy()
	switch ms := idMillis(g.now()); {
	case ms > g.ms:
		g.ms = ms
		g.seed(entropy)
	default:
		step := uint64(binary.BigEndian.Uint32(entropy[:4])) + 1
		lo := g.lo + step
		if lo < g.lo {
			g.hi++
		}
		g.lo = lo
		if g.hi > idHiMask {
			g.ms++
			g.seed(entropy)
		}
	}
	return composeUUIDv7(g.ms, g.hi, g.lo)
}

// NewString returns the next id in lower-case UUID text form. Formatting the
// value directly avoids the extra allocation uuid.UUID.String makes.
func (g *IDGenerator) NewString() string {
	id := g.New()
	var out [36]byte
	hex.Encode(out[0:8], id[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], id[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], id[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], id[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], id[10:16])
	return string(out[:])
}

// takeEntropy returns the next 16 random bytes while g.mu is held. A chunk
// keeps one crypto/rand read for 64 ids instead of one read per id.
func (g *IDGenerator) takeEntropy() [16]byte {
	if g.pos == 0 {
		// crypto/rand.Read never returns an error; it stops the process instead.
		_, _ = rand.Read(g.entropy[:])
	}
	offset := g.pos * 16
	g.pos = (g.pos + 1) % (len(g.entropy) / 16)
	var entropy [16]byte
	copy(entropy[:], g.entropy[offset:offset+16])
	return entropy
}

// seed fills the random part with its top bit clear, which leaves room to
// advance it within the same millisecond.
func (g *IDGenerator) seed(entropy [16]byte) {
	g.hi = uint64(binary.BigEndian.Uint16(entropy[4:6])) & (idHiMask >> 1)
	g.lo = binary.BigEndian.Uint64(entropy[8:])
}

// composeUUIDv7 lays out 48 bits of milliseconds, the version, and 74 bits split
// around the variant.
func composeUUIDv7(ms, hi, lo uint64) uuid.UUID {
	randA := (hi<<2 | lo>>62) & 0x0fff //nolint:mnd // The 12 rand_a bits of RFC 9562.
	randB := lo & (1<<62 - 1)

	var id uuid.UUID
	binary.BigEndian.PutUint64(id[:8], ms<<16|0x7000|randA)
	binary.BigEndian.PutUint64(id[8:], 1<<63|randB)
	return id
}

func idMillis(t time.Time) uint64 {
	ms := t.UnixMilli()
	switch {
	case ms < 0:
		return 0
	case ms > idMaxMillis:
		return idMaxMillis
	default:
		return uint64(ms)
	}
}

// IDTime returns the creation time held in a UUIDv7, to the millisecond.
func IDTime(id uuid.UUID) time.Time {
	ms := binary.BigEndian.Uint64(id[:8]) >> 16
	return time.UnixMilli(int64(ms)).UTC()
}

// RetentionCutoffID returns the smallest UUIDv7 of the millisecond that holds t.
// Every id made in an earlier millisecond sorts below it and every id made in
// that millisecond or later does not, so "id < cutoff" deletes only rows that
// are older than t.
func RetentionCutoffID(t time.Time) uuid.UUID {
	return composeUUIDv7(idMillis(t), 0, 0)
}
