package crypto

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tidwall/gjson"

	"strait/internal/domain"
)

// RunTokenClaims is what a run token says: the run (the subject), the attempt,
// and the claim of that attempt the holder was handed. A worker task's token also
// names its assignment.
type RunTokenClaims struct {
	jwt.RegisteredClaims

	Attempt int `json:"attempt,omitempty"`
	// Claim is the claim generation of the run when it was handed out. A run
	// that moved on carries a higher one, which is how a late holder is refused.
	Claim        int64  `json:"claim,omitempty"`
	AssignmentID string `json:"assignment_id,omitempty"`
	// Workflow marks the token of a workflow call. The token of a call is signed with the same key and issuer
	// as a job's run token, so the SDK plane reads this claim to keep a call token to the routes of the
	// workflow protocol.
	Workflow bool `json:"wf,omitempty"`
}

//nolint:gosec // the public JOSE header names the standard algorithm, not a credential
const runTokenJWTHeaderJSON = `{"alg":"HS256","typ":"JWT"}`

var runTokenJWTHeader = base64.RawURLEncoding.EncodeToString([]byte(runTokenJWTHeaderJSON))

const maxPooledRunTokenBuffer = 4096

var runTokenBufferPool = sync.Pool{New: func() any {
	buf := make([]byte, 0, 512)
	return &buf
}}

func takeRunTokenBuffer() *[]byte {
	buf, ok := runTokenBufferPool.Get().(*[]byte)
	if !ok {
		panic("crypto: run token buffer pool holds an unexpected value")
	}
	return buf
}

// SignRunToken signs claims as a run token that stops working at expiresAt. The
// issuer and the issue time are set here.
func SignRunToken(key string, claims RunTokenClaims, expiresAt time.Time) (string, error) {
	if key == "" {
		return "", ErrMissingSecret
	}
	issuedAt := time.Now().Truncate(time.Second)
	var payloadBuffer [512]byte
	payload := appendRunTokenPayload(payloadBuffer[:0], claims, issuedAt, expiresAt)
	pooled := takeRunTokenBuffer()
	buf := (*pooled)[:0]
	buf = append(buf, runTokenJWTHeader...)
	buf = append(buf, '.')
	buf = base64.RawURLEncoding.AppendEncode(buf, payload)
	signingLength := len(buf)
	scratch := hmacBeginString(key)
	_, _ = scratch.hash.Write(buf[:signingLength])
	sum := hmacEnd(scratch)
	buf = append(buf, '.')
	buf = base64.RawURLEncoding.AppendEncode(buf, sum[:])
	signed := string(buf)
	if cap(buf) <= maxPooledRunTokenBuffer {
		*pooled = buf[:0]
		runTokenBufferPool.Put(pooled)
	}
	return signed, nil
}

//nolint:gocognit,maintidx // one branch per JWT claim keeps the wire format explicit
func appendRunTokenPayload(dst []byte, claims RunTokenClaims, issuedAt, expiresAt time.Time) []byte {
	dst = append(dst, '{')
	first := true
	key := func(name string) {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendRunTokenJSONString(dst, name)
		dst = append(dst, ':')
	}
	stringField := func(name, value string) {
		if value == "" {
			return
		}
		key(name)
		dst = appendRunTokenJSONString(dst, value)
	}
	intField := func(name string, value int64, omitZero bool) {
		if omitZero && value == 0 {
			return
		}
		key(name)
		dst = strconv.AppendInt(dst, value, 10)
	}
	stringField("iss", domain.RunTokenIssuer)
	stringField("sub", claims.Subject)
	if len(claims.Audience) > 0 {
		key("aud")
		if len(claims.Audience) == 1 && !jwt.MarshalSingleStringAsArray {
			dst = appendRunTokenJSONString(dst, claims.Audience[0])
		} else {
			dst = append(dst, '[')
			for i, audience := range claims.Audience {
				if i > 0 {
					dst = append(dst, ',')
				}
				dst = appendRunTokenJSONString(dst, audience)
			}
			dst = append(dst, ']')
		}
	}
	intField("exp", expiresAt.Truncate(time.Second).Unix(), false)
	if claims.NotBefore != nil {
		intField("nbf", claims.NotBefore.Truncate(time.Second).Unix(), false)
	}
	intField("iat", issuedAt.Unix(), false)
	stringField("jti", claims.ID)
	intField("attempt", int64(claims.Attempt), true)
	intField("claim", claims.Claim, true)
	stringField("assignment_id", claims.AssignmentID)
	if claims.Workflow {
		key("wf")
		dst = append(dst, "true"...)
	}
	dst = append(dst, '}')
	return dst
}

func appendRunTokenJSONString(dst []byte, value string) []byte {
	for i := range len(value) {
		c := value[i]
		if c < 0x20 || c == '\\' || c == '"' || c == '<' || c == '>' || c == '&' || c >= 0x80 {
			quoted, _ := json.Marshal(value) //nolint:errchkjson // a string always marshals.
			return append(dst, quoted...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, value...)
	return append(dst, '"')
}

// ParseRunToken checks the signature, issuer and expiry of a run token. A token
// with no expiry is refused. What the claims say still has to be checked against
// the run.
func ParseRunToken(key, token string, now func() time.Time) (*RunTokenClaims, error) {
	if key == "" {
		return nil, ErrMissingSecret
	}
	headerSeg, rest, ok := strings.Cut(token, ".")
	if !ok {
		return nil, malformedRunToken("missing header separator")
	}
	payloadSeg, sigSeg, ok := strings.Cut(rest, ".")
	if !ok || strings.Contains(sigSeg, ".") {
		return nil, malformedRunToken("wrong number of segments")
	}
	if headerSeg != runTokenJWTHeader {
		raw, decodeErr := base64.RawURLEncoding.DecodeString(headerSeg)
		if decodeErr == nil && gjson.ValidBytes(raw) {
			return nil, fmt.Errorf("parse run token: %w: unexpected signing method", jwt.ErrTokenSignatureInvalid)
		}
		return nil, malformedRunToken("unexpected signing method")
	}
	signature, err := base64.RawURLEncoding.DecodeString(sigSeg)
	if err != nil {
		return nil, malformedRunToken("signature is not base64url")
	}
	scratch := hmacBeginString(key)
	hmacWriteString(scratch, headerSeg)
	_, _ = scratch.hash.Write(hmacSigningSeparator)
	hmacWriteString(scratch, payloadSeg)
	sum := hmacEnd(scratch)
	if !ConstantTimeEqual(signature, sum[:]) {
		return nil, fmt.Errorf("parse run token: %w", jwt.ErrTokenSignatureInvalid)
	}
	payload, err := base64.RawURLEncoding.DecodeString(payloadSeg)
	if err != nil {
		return nil, malformedRunToken("payload is not base64url")
	}
	claims, err := parseRunTokenClaims(payload, now())
	if err != nil {
		return nil, err
	}
	return claims, nil
}

func malformedRunToken(reason string) error {
	return fmt.Errorf("parse run token: %w: %s", jwt.ErrTokenMalformed, reason)
}

//nolint:gocognit,gocyclo,cyclop,maintidx // one branch per JWT claim keeps the validation order explicit
func parseRunTokenClaims(payload []byte, now time.Time) (*RunTokenClaims, error) {
	root := gjson.ParseBytes(payload)
	if !root.IsObject() {
		return nil, malformedRunToken("payload is not an object")
	}
	issuer, err := runTokenString(root, "iss")
	if err != nil {
		return nil, err
	}
	if issuer != domain.RunTokenIssuer {
		return nil, fmt.Errorf("parse run token: %w", jwt.ErrTokenInvalidIssuer)
	}
	expiresAt, hasExpiry, err := runTokenNumericDate(root, "exp")
	if err != nil {
		return nil, err
	}
	if !hasExpiry {
		return nil, fmt.Errorf("parse run token: %w: exp", jwt.ErrTokenRequiredClaimMissing)
	}
	if !now.Before(expiresAt.Time) {
		return nil, fmt.Errorf("parse run token: %w", jwt.ErrTokenExpired)
	}
	notBefore, hasNotBefore, err := runTokenNumericDate(root, "nbf")
	if err != nil {
		return nil, err
	}
	if hasNotBefore && now.Before(notBefore.Time) {
		return nil, fmt.Errorf("parse run token: %w", jwt.ErrTokenNotValidYet)
	}
	issuedAt, hasIssuedAt, err := runTokenNumericDate(root, "iat")
	if err != nil {
		return nil, err
	}
	subject, err := runTokenString(root, "sub")
	if err != nil {
		return nil, err
	}
	id, err := runTokenString(root, "jti")
	if err != nil {
		return nil, err
	}
	assignmentID, err := runTokenString(root, "assignment_id")
	if err != nil {
		return nil, err
	}
	audience, err := runTokenAudience(root)
	if err != nil {
		return nil, err
	}
	attempt, err := runTokenInt(root, "attempt")
	if err != nil {
		return nil, err
	}
	claim, err := runTokenInt(root, "claim")
	if err != nil {
		return nil, err
	}
	workflow, err := runTokenBool(root, "wf")
	if err != nil {
		return nil, err
	}
	return &RunTokenClaims{
		Issuer:       issuer,
		Subject:      subject,
		Audience:     audience,
		ExpiresAt:    &expiresAt,
		NotBefore:    numericDateIf(notBefore, hasNotBefore),
		IssuedAt:     numericDateIf(issuedAt, hasIssuedAt),
		ID:           id,
		Attempt:      int(attempt),
		Claim:        claim,
		AssignmentID: assignmentID,
		Workflow:     workflow,
	}, nil
}

func runTokenString(root gjson.Result, name string) (string, error) {
	result := root.Get(name)
	if !result.Exists() {
		return "", nil
	}
	if result.Type != gjson.String {
		return "", malformedRunToken(name + " is not a string")
	}
	return result.Str, nil
}

func runTokenBool(root gjson.Result, name string) (bool, error) {
	result := root.Get(name)
	if !result.Exists() {
		return false, nil
	}
	switch result.Type {
	case gjson.True:
		return true, nil
	case gjson.False:
		return false, nil
	default:
		return false, malformedRunToken(name + " is not a boolean")
	}
}

func runTokenInt(root gjson.Result, name string) (int64, error) {
	result := root.Get(name)
	if !result.Exists() {
		return 0, nil
	}
	if result.Type != gjson.Number {
		return 0, malformedRunToken(name + " is not a number")
	}
	value, err := strconv.ParseInt(result.Raw, 10, 64)
	if err != nil {
		return 0, malformedRunToken(name + " is not an integer")
	}
	return value, nil
}

// runTokenNumericDate reads the time claim name. It is false when the token has none.
func runTokenNumericDate(root gjson.Result, name string) (jwt.NumericDate, bool, error) {
	result := root.Get(name)
	if !result.Exists() {
		return jwt.NumericDate{}, false, nil
	}
	if result.Type != gjson.Number {
		return jwt.NumericDate{}, false, malformedRunToken(name + " is not a number")
	}
	seconds, err := strconv.ParseFloat(result.Raw, 64)
	if err != nil {
		return jwt.NumericDate{}, false, malformedRunToken(name + " is not a timestamp")
	}
	whole := int64(seconds)
	nanos := int64((seconds - float64(whole)) * float64(time.Second))
	return jwt.NumericDate{Time: time.Unix(whole, nanos)}, true, nil
}

// numericDateIf is &date when present, else nil, as RunTokenClaims holds an absent time claim.
func numericDateIf(date jwt.NumericDate, present bool) *jwt.NumericDate {
	if !present {
		return nil
	}
	return &date
}

func runTokenAudience(root gjson.Result) (jwt.ClaimStrings, error) {
	result := root.Get("aud")
	if !result.Exists() {
		return nil, nil
	}
	switch result.Type {
	case gjson.String:
		return jwt.ClaimStrings{result.Str}, nil
	case gjson.JSON:
		if !result.IsArray() {
			return nil, malformedRunToken("aud is not a string or array")
		}
		var audience jwt.ClaimStrings
		var bad bool
		result.ForEach(func(_, item gjson.Result) bool {
			if item.Type != gjson.String {
				bad = true
				return false
			}
			audience = append(audience, item.Str)
			return true
		})
		if bad {
			return nil, malformedRunToken("aud contains a non-string")
		}
		return audience, nil
	default:
		return nil, malformedRunToken("aud is not a string or array")
	}
}
