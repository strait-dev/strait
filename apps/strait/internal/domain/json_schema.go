package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

// jsonNull is the JSON null literal.
const jsonNull = "null"

const (
	// JSONSchemaMaxDepth bounds how deep a schema is followed.
	JSONSchemaMaxDepth    = 32
	payloadSchemaCacheCap = 256
	bitsPerWord           = 64
	maxFastIntDigits      = 18
)

const (
	mustBeObject  = "must be object"
	mustBeArray   = "must be array"
	mustBeString  = "must be string"
	mustBeNumber  = "must be number"
	mustBeInteger = "must be integer"
	mustBeBoolean = "must be boolean"
	mustBeNull    = "must be null"
)

// errJSONSchemaSlowPath asks ValidateJSONSchema to re-run on the decoded value.
var errJSONSchemaSlowPath = errors.New("json schema validation needs decoded fallback")

// errJSONSchemaRawInvalid marks a raw payload that failed the schema. Raw
// validation only chooses between accepting and re-running decoded validation,
// which builds the reported error and path.
var errJSONSchemaRawInvalid = errors.New("raw payload does not satisfy schema")

var parsedPayloadSchemaCache = payloadSchemaCache{
	entries: make(map[string]*compiledJSONSchema, payloadSchemaCacheCap),
}

type payloadSchemaCache struct {
	mu      sync.RWMutex
	entries map[string]*compiledJSONSchema
}

type schemaKind uint8

const (
	schemaTypeNone schemaKind = iota
	schemaTypeObject
	schemaTypeArray
	schemaTypeString
	schemaTypeNumber
	schemaTypeInteger
	schemaTypeBoolean
	schemaTypeNull
)

type compiledJSONSchema struct {
	typ        schemaKind
	required   []string
	properties []compiledJSONSchemaProperty
	fields     map[string]compiledObjectField
	items      *compiledJSONSchema
}

type compiledJSONSchemaProperty struct {
	key    string
	schema *compiledJSONSchema
}

// compiledObjectField stores indices plus one so the zero value means absent.
type compiledObjectField struct {
	property int
	required int
}

var emptyCompiledJSONSchema = &compiledJSONSchema{}

type payloadSchemaPathSegment struct {
	key     string
	index   int
	isIndex bool
}

// rawJSONSchemaValidator walks the payload bytes with no path storage, so its
// state stays on the stack on the success path. Validation errors are reported
// by re-running on the decoded value.
type rawJSONSchemaValidator struct {
	payload []byte
	pos     int
}

type jsonSchemaValidator struct {
	path []payloadSchemaPathSegment
}

// ValidateJSONSchema checks value against the JSON Schema subset Strait
// supports: type, properties, required and items. An empty schema accepts every
// value. Error text names the path that failed, never the value at it.
//
// Schemas are compiled once and cached. Validation walks the raw payload after
// a syntax check, so the success path allocates no path or value tree and
// matches decoding into any followed by schema validation:
//   - JSON numbers must fit float64, as json.Unmarshal into any requires.
//   - integer checks num == float64(int64(num)) on the decoded float64, so 1,
//     1.0 and 1e2 pass while 1.5 fails.
//   - duplicate object keys keep the last value, as map decoding does.
//
// Any failure or ambiguous payload re-runs on the decoded value, so decode
// errors and duplicate keys keep their json.Unmarshal semantics exactly.
func ValidateJSONSchema(payload, schema json.RawMessage) error {
	if len(schema) == 0 {
		return nil
	}

	compiled, err := parsedPayloadSchemaCache.getOrParse(schema)
	if err != nil {
		return fmt.Errorf("invalid payload_schema: %w", err)
	}

	if len(payload) == 0 {
		return validateEmptyPayload(compiled)
	}
	if !json.Valid(payload) {
		return payloadNotValidJSON(payload)
	}
	return validateRawPayload(payload, compiled)
}

func validateEmptyPayload(schema *compiledJSONSchema) error {
	var validator jsonSchemaValidator
	return validator.validateDecodedValue(nil, schema, 0)
}

func payloadNotValidJSON(payload []byte) error {
	var value any
	if err := json.Unmarshal(payload, &value); err != nil {
		return fmt.Errorf("payload is not valid JSON: %w", err)
	}
	return errors.New("payload is not valid JSON")
}

func validateRawPayload(payload []byte, schema *compiledJSONSchema) error {
	validator := rawJSONSchemaValidator{payload: payload}
	if err := validator.validateValue(schema, 0); err != nil {
		return validateDecodedPayload(payload, schema)
	}
	return nil
}

func validateDecodedPayload(payload []byte, schema *compiledJSONSchema) error {
	var value any
	if err := json.Unmarshal(payload, &value); err != nil {
		return fmt.Errorf("payload is not valid JSON: %w", err)
	}
	var validator jsonSchemaValidator
	return validator.validateDecodedValue(value, schema, 0)
}

func (c *payloadSchemaCache) getOrParse(schema json.RawMessage) (*compiledJSONSchema, error) {
	if cached := c.lookup(schema); cached != nil {
		return cached, nil
	}

	var parsed map[string]any
	if err := json.Unmarshal(schema, &parsed); err != nil {
		return nil, err
	}
	compiled := compileJSONSchema(parsed, 0)
	return c.store(schema, compiled), nil
}

// lookup returns the compiled schema cached for schema, or nil. The cache never holds nil: compileJSONSchema
// always returns a schema.
func (c *payloadSchemaCache) lookup(schema json.RawMessage) *compiledJSONSchema {
	c.mu.RLock()
	compiled := c.entries[string(schema)]
	c.mu.RUnlock()
	return compiled
}

func (c *payloadSchemaCache) store(schema json.RawMessage, compiled *compiledJSONSchema) *compiledJSONSchema {
	key := string(schema)
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.entries[key]; existing != nil {
		return existing
	}
	if len(c.entries) >= payloadSchemaCacheCap {
		c.entries = make(map[string]*compiledJSONSchema, payloadSchemaCacheCap)
	}
	c.entries[key] = compiled
	return compiled
}

func compileJSONSchema(node map[string]any, depth int) *compiledJSONSchema {
	if depth > JSONSchemaMaxDepth {
		return emptyCompiledJSONSchema
	}

	compiled := &compiledJSONSchema{}
	rawType, ok := node["type"].(string)
	if !ok {
		return compiled
	}
	compiled.typ = schemaTypeFromName(rawType)
	switch compiled.typ {
	case schemaTypeObject:
		compileObjectSchema(compiled, node, depth)
	case schemaTypeArray:
		compileArraySchema(compiled, node, depth)
	default:
	}
	return compiled
}

func schemaTypeFromName(name string) schemaKind {
	switch name {
	case "object":
		return schemaTypeObject
	case "array":
		return schemaTypeArray
	case "string":
		return schemaTypeString
	case "number":
		return schemaTypeNumber
	case "integer":
		return schemaTypeInteger
	case "boolean":
		return schemaTypeBoolean
	case jsonNull:
		return schemaTypeNull
	default:
		return schemaTypeNone
	}
}

func compileObjectSchema(compiled *compiledJSONSchema, node map[string]any, depth int) {
	required, requiredIndex := compileRequiredKeys(node)
	compiled.required = required
	compiled.properties, compiled.fields = compileObjectProperties(node, requiredIndex, depth)
}

//nolint:gocritic // unnamed results are clear from the signature
func compileRequiredKeys(node map[string]any) ([]string, map[string]int) {
	raw, ok := node["required"].([]any)
	if !ok {
		return nil, nil
	}
	keys := make([]string, 0, len(raw))
	index := make(map[string]int, len(raw))
	for _, item := range raw {
		key, ok := item.(string)
		if !ok {
			continue
		}
		if _, seen := index[key]; seen {
			continue
		}
		index[key] = len(keys) + 1
		keys = append(keys, key)
	}
	return keys, index
}

//nolint:gocritic // unnamed results are clear from the signature
func compileObjectProperties(
	node map[string]any,
	requiredIndex map[string]int,
	depth int,
) ([]compiledJSONSchemaProperty, map[string]compiledObjectField) {
	raw, _ := node["properties"].(map[string]any)
	properties := make([]compiledJSONSchemaProperty, 0, len(raw))
	fields := make(map[string]compiledObjectField, len(raw)+len(requiredIndex))
	if len(raw) > 0 {
		keys := make([]string, 0, len(raw))
		for key := range raw {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			sub, ok := raw[key].(map[string]any)
			if !ok {
				continue
			}
			properties = append(properties, compiledJSONSchemaProperty{
				key:    key,
				schema: compileJSONSchema(sub, depth+1),
			})
			fields[key] = compiledObjectField{property: len(properties)}
		}
	}
	for key, requiredIndexValue := range requiredIndex {
		field := fields[key]
		field.required = requiredIndexValue
		fields[key] = field
	}
	if len(properties) == 0 && len(fields) == 0 {
		return nil, nil
	}
	return properties, fields
}

func compileArraySchema(compiled *compiledJSONSchema, node map[string]any, depth int) {
	if items, ok := node["items"].(map[string]any); ok {
		compiled.items = compileJSONSchema(items, depth+1)
	}
}

func (s *compiledJSONSchema) lookupField(payload []byte, start, end int) (compiledObjectField, bool) {
	raw := payload[start:end]
	if !keyNeedsJSONDecode(raw) {
		field, ok := s.fields[string(raw)]
		return field, ok
	}
	var decoded string
	if err := json.Unmarshal(payload[start-1:end+1], &decoded); err != nil {
		return compiledObjectField{}, false
	}
	field, ok := s.fields[decoded]
	return field, ok
}

func keyNeedsJSONDecode(raw []byte) bool {
	nonASCII := false
	for _, b := range raw {
		if b == '\\' {
			return true
		}
		if b >= utf8.RuneSelf {
			nonASCII = true
		}
	}
	return nonASCII && !utf8.Valid(raw)
}

func (v *rawJSONSchemaValidator) validateValue(schema *compiledJSONSchema, depth int) error {
	if depth > JSONSchemaMaxDepth {
		return errJSONSchemaRawInvalid
	}
	v.skipWhitespace()
	switch schema.typ {
	case schemaTypeNone:
		return v.skipValue()
	case schemaTypeObject:
		return v.validateObject(schema, depth)
	case schemaTypeArray:
		return v.validateArray(schema, depth)
	case schemaTypeString:
		return v.validateStringValue()
	case schemaTypeNumber:
		return v.validateNumber(false)
	case schemaTypeInteger:
		return v.validateNumber(true)
	case schemaTypeBoolean:
		return v.validateBooleanValue()
	case schemaTypeNull:
		return v.validateNullValue()
	}
	return nil
}

func (v *rawJSONSchemaValidator) validateStringValue() error {
	if v.payload[v.pos] != '"' {
		return errJSONSchemaRawInvalid
	}
	v.skipString()
	return nil
}

func (v *rawJSONSchemaValidator) validateNumber(requireInteger bool) error {
	if !isNumberStart(v.payload[v.pos]) {
		return errJSONSchemaRawInvalid
	}
	token := v.scanNumberToken()
	if simpleIntegerToken(token) {
		return nil
	}
	num, err := strconv.ParseFloat(string(token), 64)
	if err != nil {
		return errJSONSchemaSlowPath
	}
	if requireInteger && num != float64(int64(num)) {
		return errJSONSchemaRawInvalid
	}
	return nil
}

func (v *rawJSONSchemaValidator) validateBooleanValue() error {
	switch v.payload[v.pos] {
	case 't':
		v.pos += len("true")
		return nil
	case 'f':
		v.pos += len("false")
		return nil
	default:
		return errJSONSchemaRawInvalid
	}
}

func (v *rawJSONSchemaValidator) validateNullValue() error {
	if v.payload[v.pos] != 'n' {
		return errJSONSchemaRawInvalid
	}
	v.pos += len(jsonNull)
	return nil
}

type objectValidationState struct {
	props    seenIndexSet
	required seenIndexSet
	firstErr error
}

func (v *rawJSONSchemaValidator) validateObject(schema *compiledJSONSchema, depth int) error {
	if v.payload[v.pos] != '{' {
		return errJSONSchemaRawInvalid
	}
	v.pos++
	state := objectValidationState{
		props:    newSeenIndexSet(len(schema.properties)),
		required: newSeenIndexSet(len(schema.required)),
	}
	v.skipWhitespace()
	if v.payload[v.pos] == '}' {
		v.pos++
		return v.finishObject(schema, &state)
	}
	for {
		if err := v.validateObjectMember(schema, depth, &state); err != nil {
			return err
		}
		v.skipWhitespace()
		if v.payload[v.pos] == '}' {
			v.pos++
			return v.finishObject(schema, &state)
		}
		v.pos++
	}
}

func (v *rawJSONSchemaValidator) validateObjectMember(
	schema *compiledJSONSchema,
	depth int,
	state *objectValidationState,
) error {
	v.skipWhitespace()
	keyStart, keyEnd := v.scanKeyBounds()
	v.skipWhitespace()
	v.pos++ // consume ':'
	v.skipWhitespace()
	valueStart := v.pos

	field, matched := schema.lookupField(v.payload, keyStart, keyEnd)
	if !matched {
		return v.skipValue()
	}
	if field.required > 0 {
		state.required.set(field.required - 1)
	}
	if field.property == 0 {
		return v.skipValue()
	}
	if state.props.set(field.property - 1) {
		return errJSONSchemaSlowPath
	}

	prop := &schema.properties[field.property-1]
	err := v.validateValue(prop.schema, depth+1)
	if err == nil {
		return nil
	}
	if errors.Is(err, errJSONSchemaSlowPath) {
		return err
	}
	if state.firstErr == nil {
		state.firstErr = err
	}
	v.pos = valueStart
	return v.skipValue()
}

func (v *rawJSONSchemaValidator) finishObject(schema *compiledJSONSchema, state *objectValidationState) error {
	for index := range schema.required {
		if state.required.has(index) {
			continue
		}
		return errJSONSchemaRawInvalid
	}
	return state.firstErr
}

func (v *rawJSONSchemaValidator) validateArray(schema *compiledJSONSchema, depth int) error {
	if v.payload[v.pos] != '[' {
		return errJSONSchemaRawInvalid
	}
	v.pos++
	v.skipWhitespace()
	if v.payload[v.pos] == ']' {
		v.pos++
		return nil
	}
	for {
		if err := v.validateArrayItem(schema, depth); err != nil {
			return err
		}
		v.skipWhitespace()
		if v.payload[v.pos] == ']' {
			v.pos++
			return nil
		}
		v.pos++
	}
}

func (v *rawJSONSchemaValidator) validateArrayItem(schema *compiledJSONSchema, depth int) error {
	if schema.items == nil {
		return v.skipValue()
	}
	return v.validateValue(schema.items, depth+1)
}

func (v *rawJSONSchemaValidator) skipValue() error {
	v.skipWhitespace()
	switch v.payload[v.pos] {
	case '{':
		return v.skipObject()
	case '[':
		return v.skipArray()
	case '"':
		v.skipString()
		return nil
	case 't':
		v.pos += len("true")
		return nil
	case 'f':
		v.pos += len("false")
		return nil
	case 'n':
		v.pos += len(jsonNull)
		return nil
	default:
		return v.skipNumber()
	}
}

func (v *rawJSONSchemaValidator) skipNumber() error {
	token := v.scanNumberToken()
	if simpleIntegerToken(token) {
		return nil
	}
	if _, err := strconv.ParseFloat(string(token), 64); err != nil {
		return errJSONSchemaSlowPath
	}
	return nil
}

func (v *rawJSONSchemaValidator) skipObject() error {
	v.pos++
	v.skipWhitespace()
	if v.payload[v.pos] == '}' {
		v.pos++
		return nil
	}
	for {
		v.skipWhitespace()
		v.skipString()
		v.skipWhitespace()
		v.pos++ // consume ':'
		if err := v.skipValue(); err != nil {
			return err
		}
		v.skipWhitespace()
		if v.payload[v.pos] == '}' {
			v.pos++
			return nil
		}
		v.pos++
	}
}

func (v *rawJSONSchemaValidator) skipArray() error {
	v.pos++
	v.skipWhitespace()
	if v.payload[v.pos] == ']' {
		v.pos++
		return nil
	}
	for {
		if err := v.skipValue(); err != nil {
			return err
		}
		v.skipWhitespace()
		if v.payload[v.pos] == ']' {
			v.pos++
			return nil
		}
		v.pos++
	}
}

func (v *rawJSONSchemaValidator) skipWhitespace() {
	for v.pos < len(v.payload) {
		switch v.payload[v.pos] {
		case ' ', '\t', '\n', '\r':
			v.pos++
		default:
			return
		}
	}
}

func (v *rawJSONSchemaValidator) skipString() {
	v.pos++
	for v.pos < len(v.payload) {
		switch v.payload[v.pos] {
		case '\\':
			v.pos += 2
		case '"':
			v.pos++
			return
		default:
			v.pos++
		}
	}
}

//nolint:gocritic // unnamed results are clear from the signature
func (v *rawJSONSchemaValidator) scanKeyBounds() (int, int) {
	v.pos++
	start := v.pos
	for v.pos < len(v.payload) {
		switch v.payload[v.pos] {
		case '\\':
			v.pos += 2
		case '"':
			end := v.pos
			v.pos++
			return start, end
		default:
			v.pos++
		}
	}
	return start, v.pos
}

func (v *rawJSONSchemaValidator) scanNumberToken() []byte {
	start := v.pos
	for v.pos < len(v.payload) && isJSONNumberByte(v.payload[v.pos]) {
		v.pos++
	}
	return v.payload[start:v.pos]
}

func isJSONNumberByte(b byte) bool {
	switch b {
	case '-', '+', '.', 'e', 'E':
		return true
	default:
		return b >= '0' && b <= '9'
	}
}

func isNumberStart(b byte) bool {
	return b == '-' || (b >= '0' && b <= '9')
}

func simpleIntegerToken(token []byte) bool {
	if len(token) == 0 {
		return false
	}
	if token[0] == '-' {
		token = token[1:]
	}
	if len(token) == 0 || len(token) > maxFastIntDigits {
		return false
	}
	for _, b := range token {
		if b < '0' || b > '9' {
			return false
		}
	}
	return true
}

func (v *jsonSchemaValidator) validateDecodedValue(value any, schema *compiledJSONSchema, depth int) error {
	if depth > JSONSchemaMaxDepth {
		return v.depthError()
	}
	switch schema.typ {
	case schemaTypeNone:
		return nil
	case schemaTypeObject:
		return v.validateDecodedObject(value, schema, depth)
	case schemaTypeArray:
		return v.validateDecodedArray(value, schema, depth)
	case schemaTypeString:
		return v.validateDecodedString(value)
	case schemaTypeNumber:
		return v.validateDecodedNumber(value)
	case schemaTypeInteger:
		return v.validateDecodedInteger(value)
	case schemaTypeBoolean:
		return v.validateDecodedBoolean(value)
	case schemaTypeNull:
		return v.validateDecodedNull(value)
	}
	return nil
}

func (v *jsonSchemaValidator) validateDecodedObject(value any, schema *compiledJSONSchema, depth int) error {
	obj, ok := value.(map[string]any)
	if !ok {
		return v.pathError(mustBeObject)
	}
	for _, key := range schema.required {
		if _, exists := obj[key]; !exists {
			return v.requiredError(key)
		}
	}
	for index := range schema.properties {
		prop := &schema.properties[index]
		child, exists := obj[prop.key]
		if !exists {
			continue
		}
		v.path = append(v.path, payloadSchemaPathSegment{key: prop.key})
		err := v.validateDecodedValue(child, prop.schema, depth+1)
		v.path = v.path[:len(v.path)-1]
		if err != nil {
			return err
		}
	}
	return nil
}

func (v *jsonSchemaValidator) validateDecodedArray(value any, schema *compiledJSONSchema, depth int) error {
	arr, ok := value.([]any)
	if !ok {
		return v.pathError(mustBeArray)
	}
	if schema.items == nil {
		return nil
	}
	for index, item := range arr {
		v.path = append(v.path, payloadSchemaPathSegment{index: index, isIndex: true})
		err := v.validateDecodedValue(item, schema.items, depth+1)
		v.path = v.path[:len(v.path)-1]
		if err != nil {
			return err
		}
	}
	return nil
}

func (v *jsonSchemaValidator) validateDecodedString(value any) error {
	if _, ok := value.(string); !ok {
		return v.pathError(mustBeString)
	}
	return nil
}

func (v *jsonSchemaValidator) validateDecodedNumber(value any) error {
	if _, ok := value.(float64); !ok {
		return v.pathError(mustBeNumber)
	}
	return nil
}

func (v *jsonSchemaValidator) validateDecodedInteger(value any) error {
	num, ok := value.(float64)
	if !ok || num != float64(int64(num)) {
		return v.pathError(mustBeInteger)
	}
	return nil
}

func (v *jsonSchemaValidator) validateDecodedBoolean(value any) error {
	if _, ok := value.(bool); !ok {
		return v.pathError(mustBeBoolean)
	}
	return nil
}

func (v *jsonSchemaValidator) validateDecodedNull(value any) error {
	if value != nil {
		return v.pathError(mustBeNull)
	}
	return nil
}

func (v *jsonSchemaValidator) requiredError(key string) error {
	v.path = append(v.path, payloadSchemaPathSegment{key: key})
	err := fmt.Errorf("%s is required", v.pathString())
	v.path = v.path[:len(v.path)-1]
	return err
}

func (v *jsonSchemaValidator) pathError(message string) error {
	return fmt.Errorf("%s %s", v.pathString(), message)
}

func (v *jsonSchemaValidator) depthError() error {
	return fmt.Errorf("%s exceeds maximum schema nesting depth (%d)", v.pathString(), JSONSchemaMaxDepth)
}

func (v *jsonSchemaValidator) pathString() string {
	if len(v.path) == 0 {
		return "$"
	}
	var b strings.Builder
	b.Grow(v.pathEncodedLen())
	b.WriteByte('$')
	for index := range v.path {
		segment := &v.path[index]
		if segment.isIndex {
			b.WriteByte('[')
			b.WriteString(strconv.Itoa(segment.index))
			b.WriteByte(']')
			continue
		}
		b.WriteByte('.')
		b.WriteString(segment.key)
	}
	return b.String()
}

func (v *jsonSchemaValidator) pathEncodedLen() int {
	n := 1
	for index := range v.path {
		segment := &v.path[index]
		if segment.isIndex {
			n += 2 + intDigitCount(segment.index)
			continue
		}
		n += 1 + len(segment.key)
	}
	return n
}

func intDigitCount(n int) int {
	if n == 0 {
		return 1
	}
	count := 0
	for n > 0 {
		count++
		n /= 10
	}
	return count
}

type seenIndexSet struct {
	mask  uint64
	extra []uint64
}

func newSeenIndexSet(count int) seenIndexSet {
	if count <= bitsPerWord {
		return seenIndexSet{}
	}
	words := count / bitsPerWord
	if count%bitsPerWord != 0 {
		words++
	}
	return seenIndexSet{extra: make([]uint64, words)}
}

func (s *seenIndexSet) set(index int) bool {
	if s.extra == nil {
		bit := uint64(1) << (index % bitsPerWord)
		if s.mask&bit != 0 {
			return true
		}
		s.mask |= bit
		return false
	}
	wordIndex := index / bitsPerWord
	bit := uint64(1) << (index % bitsPerWord)
	if s.extra[wordIndex]&bit != 0 {
		return true
	}
	s.extra[wordIndex] |= bit
	return false
}

func (s *seenIndexSet) has(index int) bool {
	if s.extra == nil {
		return s.mask&(uint64(1)<<(index%bitsPerWord)) != 0
	}
	return s.extra[index/bitsPerWord]&(uint64(1)<<(index%bitsPerWord)) != 0
}
