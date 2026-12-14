package domain

import (
	"bytes"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

// RunKind is what a run executes.
type RunKind string

// The run kinds. An external run belongs to an agent that runs outside Strait.
const (
	RunKindJob      RunKind = "job"
	RunKindWorkflow RunKind = "workflow"
	RunKindPipeline RunKind = "pipeline"
	RunKindAgent    RunKind = "agent"
	RunKindExternal RunKind = "external"
)

const runKindSubject = "run_kind"

var runKinds = []RunKind{RunKindJob, RunKindWorkflow, RunKindPipeline, RunKindAgent, RunKindExternal}

// RunKinds returns every run kind.
func RunKinds() []RunKind { return slices.Clone(runKinds) }

// ParseRunKind reads a run kind.
func ParseRunKind(raw string) (RunKind, error) {
	kind := RunKind(raw)
	if !kind.Valid() {
		return "", &UnknownValueError{Subject: runKindSubject}
	}
	return kind, nil
}

// Valid reports whether k is one of the run kinds.
func (k RunKind) Valid() bool { return slices.Contains(runKinds, k) }

// CheckRunDefinition requires a definition for every run kind but external,
// which must not have one.
func CheckRunDefinition(kind RunKind, definition uuid.NullUUID) error {
	if !kind.Valid() {
		return &UnknownValueError{Subject: runKindSubject}
	}
	defined := definition.Valid && definition.UUID != uuid.Nil
	switch {
	case kind == RunKindExternal && definition.Valid:
		return &RunDefinitionError{Kind: kind, Missing: false}
	case kind != RunKindExternal && !defined:
		return &RunDefinitionError{Kind: kind, Missing: true}
	default:
		return nil
	}
}

// RiskTier is how risky a tool is. The zero value is unclassified, so a tier
// that was never set is not mistaken for a safe one.
//
//nolint:recvcheck // Scan and Unmarshal need pointer receivers; the rest take values.
type RiskTier string

// The risk tiers. Unclassified is stored and sent as null.
const (
	RiskTierUnclassified RiskTier = ""
	RiskTierRead         RiskTier = "read"
	RiskTierWrite        RiskTier = "write"
	RiskTierCritical     RiskTier = "critical"
)

const riskTierSubject = "risk_tier"

// ParseRiskTier reads a nullable tier; nil means unclassified.
func ParseRiskTier(raw *string) (RiskTier, error) {
	if raw == nil {
		return RiskTierUnclassified, nil
	}
	switch tier := RiskTier(*raw); tier {
	case RiskTierRead, RiskTierWrite, RiskTierCritical:
		return tier, nil
	default:
		return RiskTierUnclassified, &UnknownValueError{Subject: riskTierSubject}
	}
}

// Classified reports whether someone has set a tier.
func (t RiskTier) Classified() bool {
	return t == RiskTierRead || t == RiskTierWrite || t == RiskTierCritical
}

// String names the tier, including the unclassified case.
func (t RiskTier) String() string {
	if t == RiskTierUnclassified {
		return "unclassified"
	}
	return string(t)
}

// MarshalJSON implements json.Marshaler.
func (t RiskTier) MarshalJSON() ([]byte, error) {
	if t == RiskTierUnclassified {
		return []byte(jsonNull), nil
	}
	if !t.Classified() {
		return nil, &UnknownValueError{Subject: riskTierSubject}
	}
	return json.Marshal(string(t))
}

// UnmarshalJSON implements json.Unmarshaler.
func (t *RiskTier) UnmarshalJSON(data []byte) error {
	var raw *string
	if err := json.Unmarshal(data, &raw); err != nil {
		return &UnknownValueError{Subject: riskTierSubject}
	}
	tier, err := ParseRiskTier(raw)
	if err != nil {
		return err
	}
	*t = tier
	return nil
}

// Value implements driver.Valuer.
func (t RiskTier) Value() (driver.Value, error) {
	if t == RiskTierUnclassified {
		return nil, nil //nolint:nilnil // A nil value is SQL NULL.
	}
	if !t.Classified() {
		return nil, &UnknownValueError{Subject: riskTierSubject}
	}
	return string(t), nil
}

// Scan implements sql.Scanner.
func (t *RiskTier) Scan(src any) error {
	if src == nil {
		*t = RiskTierUnclassified
		return nil
	}
	raw, ok := scanText(src)
	if !ok {
		return &UnknownValueError{Subject: riskTierSubject}
	}
	tier, err := ParseRiskTier(&raw)
	if err != nil {
		return err
	}
	*t = tier
	return nil
}

// Tag limits. Lengths are in bytes.
const (
	MaxTags          = 32
	MaxTagKeyBytes   = 128
	MaxTagValueBytes = 128
)

// Tag is a key and value label, written key:value.
type Tag struct {
	Key   string
	Value string
}

// String returns the written form.
func (t Tag) String() string { return t.Key + ":" + t.Value }

// ParseTag splits at the first colon, so a value may hold colons. The key must
// not be empty; the value may be.
func ParseTag(raw string) (Tag, error) {
	tag, problem := splitTag(raw)
	if problem != "" {
		return Tag{}, &InvalidTagError{Problem: problem, Index: tagNoSingleIndex}
	}
	return tag, nil
}

// ParseTags reads a tag list of at most MaxTags entries.
func ParseTags(raw []string) ([]Tag, error) {
	if len(raw) > MaxTags {
		return nil, &InvalidTagError{Problem: TagTooMany, Index: tagNoSingleIndex}
	}
	tags := make([]Tag, 0, len(raw))
	for i, entry := range raw {
		tag, problem := splitTag(entry)
		if problem != "" {
			return nil, &InvalidTagError{Problem: problem, Index: i}
		}
		tags = append(tags, tag)
	}
	return tags, nil
}

func splitTag(raw string) (Tag, TagProblem) {
	// Postgres text cannot hold a NUL byte or invalid UTF-8.
	if !utf8.ValidString(raw) || strings.IndexByte(raw, 0) >= 0 {
		return Tag{}, TagBadEncoding
	}
	key, value, found := strings.Cut(raw, ":")
	switch {
	case !found:
		return Tag{}, TagNoSeparator
	case key == "":
		return Tag{}, TagEmptyKey
	case len(key) > MaxTagKeyBytes:
		return Tag{}, TagKeyTooLong
	case len(value) > MaxTagValueBytes:
		return Tag{}, TagValueTooLong
	default:
		return Tag{Key: key, Value: value}, ""
	}
}

// Value size limits, in bytes, with KB meaning 1,024 bytes.
const (
	// InlineValueLimit is the largest value stored in a database row.
	InlineValueLimit = 256 * 1024
	// MaxValueSize is the largest value Strait accepts at all.
	MaxValueSize = 10 * 1024 * 1024
)

// ValueRef points to a value kept outside the database.
type ValueRef struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// maxValueRefBytes is more than any reference Strait issues has.
const maxValueRefBytes = 1024

var errInvalidValueRef = errors.New("a value reference has a key, a size and a lowercase hex SHA-256")

// ErrStepResultRef refuses a reference as the result of a job run that is a step of a pipeline: the
// steps after it read the result itself.
var ErrStepResultRef = errors.New("a run that is a step of a pipeline cannot end with a reference, return the result itself")

// ParseValueRef reads a reference customer code sent and checks its shape. It does not say that the
// value exists or whose it is.
func ParseValueRef(document []byte) (ValueRef, error) {
	if len(document) > maxValueRefBytes {
		return ValueRef{}, errInvalidValueRef
	}
	decoder := json.NewDecoder(bytes.NewReader(document))
	decoder.DisallowUnknownFields()
	var ref ValueRef
	if err := decoder.Decode(&ref); err != nil {
		return ValueRef{}, fmt.Errorf("%w: %w", errInvalidValueRef, err)
	}
	if decoder.More() {
		return ValueRef{}, errInvalidValueRef
	}
	if err := ref.Check(); err != nil {
		return ValueRef{}, err
	}
	return ref, nil
}

// Check refuses a reference with a part that is missing or malformed.
func (r ValueRef) Check() error {
	sum, err := hex.DecodeString(r.SHA256)
	if err != nil || len(sum) != sha256.Size || hex.EncodeToString(sum) != r.SHA256 || r.Key == "" || r.Size < 1 {
		return errInvalidValueRef
	}
	return CheckValueSize(r.Size)
}

// StoredValue is a payload or result as a row holds it: the bytes, or a
// reference to them. Exactly one is set.
type StoredValue struct {
	Inline []byte
	Ref    *ValueRef
}

// CheckValueSize refuses a value above MaxValueSize.
func CheckValueSize(size int64) error {
	if size > MaxValueSize {
		return &PayloadTooLargeError{Size: size, Limit: MaxValueSize}
	}
	return nil
}

// PlaceValue decides where a value lives. Up to InlineValueLimit it is copied
// inline; above that it becomes a reference under key, which the caller uploads.
func PlaceValue(value []byte, key string) (StoredValue, error) {
	size := int64(len(value))
	if err := CheckValueSize(size); err != nil {
		return StoredValue{}, err
	}
	if size <= InlineValueLimit {
		return StoredValue{Inline: bytes.Clone(value)}, nil
	}
	sum := sha256.Sum256(value)
	return StoredValue{Ref: &ValueRef{Key: key, Size: size, SHA256: hex.EncodeToString(sum[:])}}, nil
}

// MicroUSD is an amount of money in millionths of a US dollar. Amounts are not
// negative and stay within the integers a JSON number holds exactly.
type MicroUSD int64

// MaxMicroUSD is 2^53 - 1.
const MaxMicroUSD MicroUSD = 1<<53 - 1

// Check reports whether the amount is in range.
func (m MicroUSD) Check() error {
	switch {
	case m < 0:
		return &InvalidAmountError{Problem: AmountNegative}
	case m > MaxMicroUSD:
		return &InvalidAmountError{Problem: AmountTooLarge}
	default:
		return nil
	}
}

// MicroUSDFromFloat accepts a number that is exactly a whole amount in range.
func MicroUSDFromFloat(value float64) (MicroUSD, error) {
	switch {
	case math.IsNaN(value) || value != math.Trunc(value):
		return 0, &InvalidAmountError{Problem: AmountNotWhole}
	case value < 0:
		return 0, &InvalidAmountError{Problem: AmountNegative}
	case value > float64(MaxMicroUSD):
		return 0, &InvalidAmountError{Problem: AmountTooLarge}
	default:
		return MicroUSD(value), nil
	}
}

// UnmarshalJSON accepts integer literals only. A fraction, an exponent, or a
// quoted number is refused rather than rounded.
func (m *MicroUSD) UnmarshalJSON(data []byte) error {
	if string(data) == jsonNull {
		return nil
	}
	value, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil {
		return &InvalidAmountError{Problem: AmountNotWhole}
	}
	amount := MicroUSD(value)
	if err := amount.Check(); err != nil {
		return err
	}
	*m = amount
	return nil
}

// Run metadata limits.
const (
	MaxRunMetadataBytes = 16 * 1024
	// MaxRunMetadataDepth counts nested objects and arrays, the outer object
	// included.
	MaxRunMetadataDepth = 4
	// ReservedRunMetadataPrefix marks the keys Strait writes itself.
	ReservedRunMetadataPrefix = "_"
)

// CheckRunMetadata validates the metadata a caller sets on a run: a JSON object
// within the size and depth limits whose own keys do not use the reserved
// prefix. The size is that of the bytes given.
func CheckRunMetadata(raw []byte) error {
	if len(raw) > MaxRunMetadataBytes {
		return &InvalidMetadataError{Problem: MetadataTooLarge}
	}
	if !json.Valid(raw) {
		return &InvalidMetadataError{Problem: MetadataNotObject}
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return &InvalidMetadataError{Problem: MetadataNotObject}
	}
	for key := range object {
		if strings.HasPrefix(key, ReservedRunMetadataPrefix) {
			return &InvalidMetadataError{Problem: MetadataReservedKey}
		}
	}
	if jsonDepth(raw) > MaxRunMetadataDepth {
		return &InvalidMetadataError{Problem: MetadataTooDeep}
	}
	return nil
}

// jsonDepth returns the deepest nesting of objects and arrays in valid JSON.
func jsonDepth(raw []byte) int {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	depth, deepest := 0, 0
	for {
		token, err := decoder.Token()
		if err != nil {
			return deepest
		}
		switch token {
		case json.Delim('{'), json.Delim('['):
			depth++
			deepest = max(deepest, depth)
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
	}
}

// sealedText is what every printed or encoded form of a SealedValue shows.
const sealedText = "[sealed]"

// SealedValue holds a secret inside a type that may be logged or encoded. Every
// format verb, JSON, text, and slog form prints "[sealed]"; only Reveal gives
// the value. It cannot be decoded, so a placeholder is never read back as a
// secret.
type SealedValue struct {
	// Two pointers keep fmt from walking into the bytes when a SealedValue sits
	// in an unexported field, where fmt cannot call Format: for %s or %q it
	// prints what the first pointer points to, which is only the second.
	secret **[]byte
}

// NewSealedValue copies value into a SealedValue.
func NewSealedValue(value []byte) SealedValue {
	held := bytes.Clone(value)
	ref := &held
	return SealedValue{secret: &ref}
}

// Reveal returns a copy of the secret.
func (s SealedValue) Reveal() []byte {
	if s.secret == nil {
		return nil
	}
	return bytes.Clone(**s.secret)
}

// String implements fmt.Stringer.
func (s SealedValue) String() string { return sealedText }

// Format implements fmt.Formatter, which covers verbs that skip String.
func (s SealedValue) Format(state fmt.State, _ rune) { _, _ = io.WriteString(state, sealedText) }

// MarshalJSON implements json.Marshaler.
func (s SealedValue) MarshalJSON() ([]byte, error) { return json.Marshal(sealedText) }

// MarshalText implements encoding.TextMarshaler.
func (s SealedValue) MarshalText() ([]byte, error) { return []byte(sealedText), nil }

// LogValue implements slog.LogValuer.
func (s SealedValue) LogValue() slog.Value { return slog.StringValue(sealedText) }
