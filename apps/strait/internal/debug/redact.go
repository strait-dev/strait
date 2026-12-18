package debug

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// ReaderKind is who reads a debug bundle.
type ReaderKind int

const (
	// ReaderSupport is staff of the operator. It is the zero value, so a caller that names no
	// reader gives out the least.
	ReaderSupport ReaderKind = iota
	// ReaderProject is the project itself, through its own keys and members.
	ReaderProject
)

// Policy says how the parts of a bundle are redacted. No value of it turns redaction off: the zero
// Policy is the strictest one.
type Policy struct {
	Reader ReaderKind
	// ValuesAllowed lets a support reader see payloads and outputs as the project does.
	ValuesAllowed bool
	// Key is the project's secret for hashes. With none, each Redactor makes its own, and its
	// hashes compare only with each other.
	Key crypto.Secret
	// HiddenFields are the paths the project hides, as domain.ProjectSettings holds them.
	HiddenFields []string
	// Sealed are the opened sealed values of the project, hidden wherever they appear.
	Sealed []crypto.Secret
}

const (
	// A sealed value of at least minSealedInText bytes is hidden anywhere in a text. A shorter one,
	// down to minSealedWhole, is hidden only where it is the whole value, because "1" or "true"
	// inside every other text says nothing and would hide everything.
	minSealedInText = 8
	minSealedWhole  = 4
	// maxNestedJSON is how many times JSON held in a string is opened. A string that nests deeper
	// is hidden whole.
	maxNestedJSON = 8

	hashPrefix       = "hmac-sha256:"
	privateKeyShape  = "private_key_block"
	stateMovePrefix  = "run moved to "
	stateMoveReason  = "reason"
	headerNameRegexp = `(?:(?:proxy-)?authorization|(?:set-)?cookie|x-[a-z0-9-]+|[a-z0-9-]*-(?:key|token|secret|signature))`
)

var (
	// linkPattern finds an absolute URL, or one name and value of a query string on its own.
	linkPattern = regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://[^\s"<>]+|[?&][^=&\s"<>#?]+=[^&\s"<>#]+`)
	// headerPattern finds a header line in a text, with its value up to the end of the line.
	headerPattern = regexp.MustCompile(`(?i)\b(` + headerNameRegexp + `\\*["']?\s*[:=]\s*)([^\r\n]+)`)
	headerName    = regexp.MustCompile(`(?i)^` + headerNameRegexp + `$`)

	secretShapes = crypto.SecretShapes()

	errUnknownPart = errors.New("debug: a bundle part has a type that redaction does not know")
)

// Redactor hides what a reader of one project's debug bundles may not see. It is safe for
// concurrent use.
type Redactor struct {
	key          crypto.Secret
	hiddenFields []string
	hidesValues  bool
	sealedText   *strings.Replacer
	sealedWhole  map[string]string
}

// NewRedactor returns the Redactor of a policy.
func NewRedactor(policy Policy) (*Redactor, error) {
	r := &Redactor{
		key:          policy.Key,
		hiddenFields: slices.Clone(policy.HiddenFields),
		hidesValues:  policy.Reader != ReaderProject && !policy.ValuesAllowed,
		sealedWhole:  make(map[string]string, len(policy.Sealed)),
	}
	if r.key.Len() == 0 {
		key, err := crypto.NewHiddenFieldKey()
		if err != nil {
			return nil, fmt.Errorf("debug redactor: %w", err)
		}
		r.key = key
	}
	if _, err := crypto.HashHiddenField(r.key, nil); err != nil {
		return nil, fmt.Errorf("debug redactor: %w", err)
	}

	var inText []string
	for _, secret := range policy.Sealed {
		for _, form := range sealedForms(string(secret.Reveal())) {
			r.sealedWhole[form] = r.hash([]byte(form))
			if len(form) >= minSealedInText {
				inText = append(inText, form)
			}
		}
	}
	// A value that holds another one is replaced first.
	slices.SortFunc(inText, func(a, b string) int { return len(b) - len(a) })
	pairs := make([]string, 0, 2*len(inText))
	for _, form := range inText {
		pairs = append(pairs, form, r.sealedWhole[form])
	}
	r.sealedText = strings.NewReplacer(pairs...)
	return r, nil
}

// sealedForms lists the texts that give a sealed value away: the value, its parts when it is a JSON
// document such as the tokens of a connection, and each of them as a URL or a JSON text writes it.
func sealedForms(value string) []string {
	plain := []string{value, strings.TrimSpace(value)}
	if decoded, err := decodeJSON([]byte(value)); err == nil {
		plain = appendStrings(plain, decoded)
	}
	var forms []string
	for _, text := range plain {
		if len(text) < minSealedWhole {
			continue
		}
		forms = append(forms, text, url.QueryEscape(text), url.PathEscape(text))
		if quoted, err := json.Marshal(text); err == nil {
			forms = append(forms, string(quoted[1:len(quoted)-1]))
		}
	}
	return forms
}

func appendStrings(texts []string, value any) []string {
	switch v := value.(type) {
	case string:
		texts = append(texts, v)
	case []any:
		for _, item := range v {
			texts = appendStrings(texts, item)
		}
	case map[string]any:
		for _, item := range v {
			texts = appendStrings(texts, item)
		}
	}
	return texts
}

// Redact returns a copy of a part of a debug bundle that the reader may see. Every part goes
// through it. It keeps the number and the order of what the part holds, and does not change part.
//
// It goes by type, so a new part is covered without a word about it: JSON and string maps are
// values, every other string is a text, and a field that JSON leaves out is dropped. A type it
// cannot read is an error.
func Redact[T any](r *Redactor, part T) (T, error) {
	var none T
	out, err := r.copyOf(reflect.ValueOf(&part).Elem())
	if err != nil {
		return none, err
	}
	redacted, ok := reflect.TypeAssert[T](out)
	if !ok {
		return none, fmt.Errorf("%w: %T", errUnknownPart, part)
	}
	return redacted, nil
}

//nolint:cyclop,gocyclo // One case per kind of value a part can hold.
func (r *Redactor) copyOf(v reflect.Value) (reflect.Value, error) {
	switch v.Interface().(type) {
	case time.Time:
		return v, nil
	case json.RawMessage:
		return reflect.ValueOf(r.value(v.Bytes(), nil)), nil
	case map[string]string:
		return reflect.ValueOf(r.labels(v.Interface().(map[string]string), r.hidesValues)), nil //nolint:forcetypeassert // The case is the assertion.
	case domain.RunStateName, domain.FailureReason, domain.ExecutionMode, domain.RunKind, domain.PipelineRunStatus,
		domain.StepRunStatus, domain.UndoState, domain.DebugWord:
		// Words of Strait, which the database checks or the bundle writes.
		return v, nil
	}
	switch v.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		return v, nil
	case reflect.String:
		return reflect.ValueOf(r.text(v.String())).Convert(v.Type()), nil
	case reflect.Pointer:
		if v.IsNil() {
			return v, nil
		}
		elem, err := r.copyOf(v.Elem())
		if err != nil {
			return v, err
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(elem)
		return out, nil
	case reflect.Slice:
		if v.IsNil() || v.Type().Elem().Kind() == reflect.Uint8 {
			return sliceWithoutText(v)
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			item, err := r.copyOf(v.Index(i))
			if err != nil {
				return v, err
			}
			out.Index(i).Set(item)
		}
		return out, nil
	case reflect.Struct:
		return r.copyOfStruct(v)
	default:
		return v, fmt.Errorf("%w: %s", errUnknownPart, v.Type())
	}
}

// sliceWithoutText passes a nil slice and refuses bytes, whose meaning is not known.
func sliceWithoutText(v reflect.Value) (reflect.Value, error) {
	if v.IsNil() {
		return v, nil
	}
	return v, fmt.Errorf("%w: %s", errUnknownPart, v.Type())
}

func (r *Redactor) copyOfStruct(v reflect.Value) (reflect.Value, error) {
	switch part := v.Interface().(type) {
	case domain.JobRun, domain.PipelineRun, domain.RunAttempt:
		return r.copyOfRun(v)
	case domain.RunEvent:
		message, data := part.Message, part.Data
		part.Message, part.Data = "", nil
		return finish(r, part, func(out *domain.RunEvent) {
			out.Message = r.eventMessage(part.Type, message)
			if part.Type == domain.EventStateChange {
				// The event of a canceled run repeats the error of the run.
				out.Data = r.value(data, []string{stateMoveReason})
				return
			}
			out.Data = r.value(data, nil)
		})
	case domain.RunOutput:
		value := part.Value
		part.Value = nil
		return finish(r, part, func(out *domain.RunOutput) { out.Value = r.output(part.OutputKey, value) })
	case domain.PipelineStepRun, domain.PipelineStepDecision, domain.WorkflowJournalStep:
		return r.copyOfStep(v)
	case domain.DeclaredError:
		message := part.Message
		part.Message = ""
		return finish(r, part, func(out *domain.DeclaredError) { out.Message = r.hashText(message) })
	case domain.ValueRef:
		return finish(r, part, func(out *domain.ValueRef) {
			if r.hidesValues {
				// The key leads to a value that was not redacted.
				out.Key = r.hashText(part.Key)
			}
		})
	}
	return r.copyOfFields(v)
}

// copyOfRun redacts a run or one attempt of it.
func (r *Redactor) copyOfRun(v reflect.Value) (reflect.Value, error) {
	switch part := v.Interface().(type) {
	case domain.JobRun:
		message, tags := part.Error, part.Tags
		part.Error, part.Tags = "", nil
		return finish(r, part, func(out *domain.JobRun) {
			out.Error = r.failure(part.Status, part.FailureReason, message)
			out.Tags = r.labels(tags, r.hidesValues)
			if r.hidesValues {
				// The customer makes these keys from its own data, such as an order or an email.
				out.IdempotencyKey = r.hashText(part.IdempotencyKey)
				out.ConcurrencyKey = r.hashText(part.ConcurrencyKey)
			}
		})
	case domain.PipelineRun:
		message, tags := part.Error, part.Tags
		part.Error, part.Tags = "", nil
		return finish(r, part, func(out *domain.PipelineRun) {
			out.Error = r.errorText(endedText("the pipeline run", string(part.Status)), message)
			out.Tags = r.labels(tags, r.hidesValues)
		})
	case domain.RunAttempt:
		message := part.Error
		part.Error = ""
		return finish(r, part, func(out *domain.RunAttempt) {
			out.Error = r.errorText(endedText("the attempt", string(part.Outcome)), message)
		})
	}
	return r.copyOfFields(v)
}

// copyOfStep redacts what a bundle holds about one step.
func (r *Redactor) copyOfStep(v reflect.Value) (reflect.Value, error) {
	switch part := v.Interface().(type) {
	case domain.PipelineStepRun:
		message, output := part.Error, part.Output
		part.Error, part.Output = "", nil
		return finish(r, part, func(out *domain.PipelineStepRun) {
			out.Error = r.errorText(endedText("the step", string(part.Status)), message)
			out.Output = r.output(part.StepRef, output)
		})
	case domain.PipelineStepDecision:
		explanation := part.Explanation
		part.Explanation = ""
		return finish(r, part, func(out *domain.PipelineStepDecision) {
			if out.Explanation = r.text(explanation); r.hidesValues {
				out.Explanation = r.hashText(explanation)
			}
		})
	case domain.WorkflowJournalStep:
		result := part.Result
		part.Result = nil
		return finish(r, part, func(out *domain.WorkflowJournalStep) { out.Result = r.output(part.Name, result) })
	}
	return r.copyOfFields(v)
}

// finish copies the fields of part by type, then sets those whose meaning the type does not tell.
func finish[T any](r *Redactor, part T, set func(*T)) (reflect.Value, error) {
	fields, err := r.copyOfFields(reflect.ValueOf(part))
	if err != nil {
		return fields, err
	}
	out := reflect.New(fields.Type())
	out.Elem().Set(fields)
	typed, ok := reflect.TypeAssert[*T](out)
	if !ok {
		return fields, fmt.Errorf("%w: %T", errUnknownPart, part)
	}
	set(typed)
	return out.Elem(), nil
}

func (r *Redactor) copyOfFields(v reflect.Value) (reflect.Value, error) {
	out := reflect.New(v.Type()).Elem()
	for i := range v.NumField() {
		field := v.Type().Field(i)
		if field.Tag.Get("json") == "-" {
			continue
		}
		if !field.IsExported() {
			return v, fmt.Errorf("%w: %s.%s", errUnknownPart, v.Type(), field.Name)
		}
		if strings.HasSuffix(field.Name, "ID") && v.Field(i).Kind() == reflect.String && uuid.Validate(v.Field(i).String()) == nil {
			// An id that Strait made. A project can keep one in a variable, and the bundle still
			// has to say which run it is about.
			out.Field(i).Set(v.Field(i))
			continue
		}
		value, err := r.copyOf(v.Field(i))
		if err != nil {
			return v, err
		}
		out.Field(i).Set(value)
	}
	return out, nil
}

// failure is the error of a run without the customer's text: what kind of failure it was, and a
// hash that tells whether two runs failed with the same message.
func (r *Redactor) failure(state domain.RunStateName, reason domain.FailureReason, message string) string {
	return r.errorText(failureText(state, reason), message)
}

// errorText puts what kind of failure it was in the place of an error text, with the hash of the text.
func (r *Redactor) errorText(kind, message string) string {
	if message == "" {
		return ""
	}
	return kind + " (" + r.hashText(message) + ")"
}

// endedText says how an attempt, a pipeline run or a step ended. Their statuses share these words.
func endedText(subject, status string) string {
	switch status {
	case string(domain.WfStatusTimedOut):
		return subject + " ran out of time"
	case string(domain.WfStatusCanceled):
		return subject + " was canceled"
	default:
		return subject + " failed"
	}
}

//nolint:exhaustive // The states and reasons with no words of their own share the last one.
func failureText(state domain.RunStateName, reason domain.FailureReason) string {
	switch reason {
	case domain.FailureReasonJobError:
		return "the job failed"
	case domain.FailureReasonSystemError:
		return "Strait failed to run the job"
	case domain.FailureReasonCrash:
		return "the process that ran the job stopped"
	case domain.FailureReasonNonRetryable:
		return "the job failed in a way that a retry cannot fix"
	case domain.FailureReasonUnreachable:
		return "the endpoint could not be reached"
	case domain.FailureReasonCodeChanged:
		return "the code that the run would resume has changed"
	}
	switch state {
	case domain.RunStateTimedOut:
		return "the run ran out of time"
	case domain.RunStateExpired:
		return "the run expired before it started"
	case domain.RunStateCanceled:
		return "the run was canceled"
	default:
		return "the last attempt failed"
	}
}

// eventMessage keeps the messages that Strait writes for a reader who may not see values. A run
// can log an event of any type, so the words decide and not the type.
func (r *Redactor) eventMessage(eventType domain.EventType, message string) string {
	state, moved := strings.CutPrefix(message, stateMovePrefix)
	if !r.hidesValues || (eventType == domain.EventStateChange && moved && domain.RunStateName(state).Valid()) {
		return r.text(message)
	}
	return r.hashText(message)
}

// output redacts the value that a run stored or a step returned under a name. The name is the first one of
// a hidden path too, so a project can hide an output that is not an object.
func (r *Redactor) output(key string, value json.RawMessage) json.RawMessage {
	if len(value) > 0 && slices.Contains(r.hiddenFields, key) {
		return r.hashJSON(value)
	}
	var below []string
	for _, path := range r.hiddenFields {
		if rest, ok := strings.CutPrefix(path, key+"."); ok {
			below = append(below, rest)
		}
	}
	return r.value(value, below)
}

// labels redacts a map of strings.
func (r *Redactor) labels(labels map[string]string, hidden bool) map[string]string {
	if labels == nil {
		return nil
	}
	out := make(map[string]string, len(labels))
	for key, text := range labels {
		switch {
		case hidden, isHeader(key), slices.Contains(r.hiddenFields, key):
			text = r.hashText(text)
		default:
			text = r.leaf(text, 0)
		}
		out[r.text(key)] = text
	}
	return out
}

// value redacts a JSON value: its hash for a reader who may not see values, else the value without
// the hidden fields and without anything secret.
func (r *Redactor) value(raw json.RawMessage, alsoHidden []string) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	if r.hidesValues {
		return r.hashJSON(raw)
	}
	decoded, err := decodeJSON(raw)
	if err != nil {
		return r.hashJSON(raw)
	}
	for _, paths := range [][]string{r.hiddenFields, alsoHidden} {
		if err := store.HideFields(decoded, paths, r.bareHash); err != nil {
			return r.hashJSON(raw)
		}
	}
	encoded, err := encodeJSON(r.walk(decoded, 0))
	if err != nil {
		return r.hashJSON(raw)
	}
	return encoded
}

func (r *Redactor) walk(value any, nested int) any {
	switch v := value.(type) {
	case string:
		return r.leaf(v, nested)
	case json.Number:
		if hash, ok := r.sealedWhole[v.String()]; ok {
			return hash
		}
		return v
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = r.walk(item, nested)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			if isHeader(key) || holdsHeaders(key, item) {
				out[r.text(key)] = r.hashLeaves(item)
				continue
			}
			out[r.text(key)] = r.walk(item, nested)
		}
		return out
	default:
		return v
	}
}

// leaf redacts a string value. JSON in a string is opened, since a key or an escape in it can hide
// a secret from a search of the text.
func (r *Redactor) leaf(s string, nested int) string {
	if hash, ok := r.sealedWhole[s]; ok {
		return hash
	}
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || !strings.ContainsRune(`{["`, rune(trimmed[0])) {
		return r.text(s)
	}
	decoded, err := decodeJSON([]byte(trimmed))
	if err != nil {
		return r.text(s)
	}
	if nested >= maxNestedJSON {
		return r.hashText(s)
	}
	encoded, err := encodeJSON(r.walk(decoded, nested+1))
	if err != nil {
		return r.hashText(s)
	}
	return r.shapes(string(encoded))
}

// text redacts a text that is not a value of its own: sealed values, header lines, the parts of a
// URL that can carry a secret, then the known formats of secrets.
func (r *Redactor) text(s string) string {
	if s == "" {
		return s
	}
	if hash, ok := r.sealedWhole[s]; ok {
		return hash
	}
	s = r.sealedText.Replace(s)
	if strings.ContainsAny(s, ":=") {
		s = headerPattern.ReplaceAllStringFunc(s, func(line string) string {
			parts := headerPattern.FindStringSubmatch(line)
			return parts[1] + r.hashText(parts[2])
		})
		s = linkPattern.ReplaceAllStringFunc(s, r.link)
	}
	return r.shapes(s)
}

// link hashes the user, the query values and the fragment of a URL, and keeps its scheme, host and
// path. For a reader who may not see values it hashes the path too. bundle.RedactWebhookURL does the
// same with a fixed marker and keeps the path; this module may not import it, and works on URLs that
// do not parse.
func (r *Redactor) link(link string) string {
	scheme, rest, absolute := strings.Cut(link, "://")
	if !absolute || strings.ContainsAny(scheme, "?&") {
		name, value, _ := strings.Cut(link, "=")
		return name + "=" + r.hashText(value)
	}

	end := strings.IndexAny(rest, `/?#\`)
	if end < 0 {
		end = len(rest)
	}
	at := strings.LastIndexByte(rest[:end], '@')
	if at < 0 && hasPassword(rest[:end]) {
		// A password with a slash in it ends the host too early.
		at = strings.LastIndexByte(rest, '@')
	}
	user := ""
	if at >= 0 {
		user, rest = r.hashText(rest[:at])+"@", rest[at+1:]
	}

	rest, fragment, hasFragment := strings.Cut(rest, "#")
	path, query, hasQuery := strings.Cut(rest, "?")
	out := scheme + "://" + user + r.hostAndPath(path)
	if hasQuery {
		pairs := strings.Split(query, "&")
		for i, pair := range pairs {
			name, value, named := strings.Cut(pair, "=")
			if named {
				pairs[i] = name + "=" + r.hashText(value)
			} else {
				pairs[i] = r.hashText(pair)
			}
		}
		out += "?" + strings.Join(pairs, "&")
	}
	if hasFragment {
		out += "#" + r.hashText(fragment)
	}
	return out
}

// hostAndPath hashes what follows the host of a URL for a reader who may not see values.
func (r *Redactor) hostAndPath(s string) string {
	slash := strings.IndexAny(s, `/\`)
	if !r.hidesValues || slash < 0 {
		return s
	}
	return s[:slash+1] + r.hashText(s[slash+1:])
}

// hasPassword reports whether what follows the last colon of a host is not a port.
func hasPassword(host string) bool {
	colon := strings.LastIndexByte(host, ':')
	return colon >= 0 && strings.Trim(host[colon+1:], "0123456789") != ""
}

// shapes replaces what has the format of a known secret.
func (r *Redactor) shapes(s string) string {
	_, found := store.RedactSecretShapes(s)
	if len(found) == 0 {
		return s
	}
	if slices.Contains(found, privateKeyShape) {
		// A key can go on in what the shape does not take, such as a second part without a first line.
		return r.hashText(s)
	}
	for _, shape := range secretShapes {
		if slices.Contains(found, shape.Name) {
			s = shape.Pattern.ReplaceAllStringFunc(s, r.hashText)
		}
	}
	// The formats were found with a marker in the place of each secret. What only a hash in that
	// place would leave gets the marker.
	if redacted, left := store.RedactSecretShapes(s); len(left) > 0 {
		return fmt.Sprint(redacted)
	}
	return s
}

// isHeader reports whether an object key is the name of a header that carries a secret.
func isHeader(key string) bool {
	switch strings.ToLower(key) {
	case "set_cookie", "proxy_authorization", "x_api_key", "api_key", "apikey":
		return true
	}
	return headerName.MatchString(key)
}

// holdsHeaders reports whether an object key names a set of headers or of query values.
func holdsHeaders(key string, value any) bool {
	name := strings.NewReplacer("_", "", "-", "").Replace(strings.ToLower(key))
	switch name {
	case "header":
		_, isText := value.(string)
		return !isText
	case "queryparams", "querystring", "rawquery", "searchparams":
		return true
	}
	return strings.HasSuffix(name, "headers")
}

// hashLeaves hashes every value under a set of headers and keeps the names.
func (r *Redactor) hashLeaves(value any) any {
	switch v := value.(type) {
	case nil:
		return nil
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = r.hashLeaves(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[r.text(key)] = r.hashLeaves(item)
		}
		return out
	default:
		return r.hashText(fmt.Sprint(v))
	}
}

func (r *Redactor) hashText(s string) string {
	if s == "" {
		return ""
	}
	return r.hash([]byte(s))
}

// hashJSON is the hash of a JSON value as a JSON string. Two texts of one value have one hash.
func (r *Redactor) hashJSON(raw json.RawMessage) json.RawMessage {
	if decoded, err := decodeJSON(raw); err == nil {
		if canonical, err := encodeJSON(decoded); err == nil {
			raw = canonical
		}
	}
	return json.RawMessage(`"` + r.hash(raw) + `"`)
}

func (r *Redactor) bareHash(value []byte) string {
	return strings.TrimPrefix(r.hash(value), hashPrefix)
}

func (r *Redactor) hash(value []byte) string {
	hash, err := crypto.HashHiddenField(r.key, value)
	if err != nil {
		// NewRedactor checked the key. A caller that destroys it later still gets no value out.
		return "[hidden]"
	}
	return hash
}

func decodeJSON(raw []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("decode bundle value: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("decode bundle value: more than one JSON value")
	}
	return value, nil
}

func encodeJSON(value any) (json.RawMessage, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, fmt.Errorf("encode bundle value: %w", err)
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}
