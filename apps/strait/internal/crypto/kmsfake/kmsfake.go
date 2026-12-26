// Package kmsfake is an in-process stand-in for the AWS KMS API, for tests. It
// speaks the KMS JSON protocol over HTTP, so the real SDK client serializes,
// signs and decodes errors exactly as it does against AWS.
//
// It implements GenerateDataKey and Decrypt for symmetric keys, with the key
// states, rotation and failures that the key provider has to handle. It is not
// a security boundary.
package kmsfake

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kms"
)

// Operations the fake answers.
const (
	OpGenerateDataKey = "GenerateDataKey"
	OpDecrypt         = "Decrypt"
)

const (
	region    = "us-east-1"
	arnPrefix = "arn:aws:kms:us-east-1:000000000000:key/"
)

type keyState int

const (
	stateEnabled keyState = iota
	stateDisabled
	statePendingDeletion
)

type fakeKey struct {
	state     keyState
	materials map[string][]byte
	current   string
}

// Request is one call the fake received.
type Request struct {
	Operation         string
	KeyID             string
	EncryptionContext map[string]string
}

// Server is a fake KMS endpoint. All methods are safe for concurrent use.
type Server struct {
	http *httptest.Server

	mu       sync.Mutex
	keys     map[string]*fakeKey
	failCode string
	failLeft int
	delay    time.Duration
	echo     bool
	requests []Request
	released chan struct{}
}

// New starts a fake with no keys. Call Close when done.
func New() *Server {
	s := &Server{keys: map[string]*fakeKey{}, released: make(chan struct{})}
	s.http = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// Close stops the server and releases delayed requests.
func (s *Server) Close() {
	close(s.released)
	s.http.Close()
}

// URL is the endpoint address.
func (s *Server) URL() string { return s.http.URL }

// Client returns a real KMS client pointed at the fake, with SDK retries off.
func (s *Server) Client() *kms.Client {
	return kms.New(kms.Options{
		Region:       region,
		BaseEndpoint: aws.String(s.http.URL),
		Credentials:  credentials.NewStaticCredentialsProvider("fake-access-key", "fake-secret-key", ""),
		Retryer:      aws.NopRetryer{},
	})
}

// CreateKey adds an enabled key and returns its ARN.
func (s *Server) CreateKey() string {
	arn := arnPrefix + randomHex(16)
	s.mu.Lock()
	defer s.mu.Unlock()
	key := &fakeKey{materials: map[string][]byte{}}
	rotate(key)
	s.keys[arn] = key
	return arn
}

// Rotate gives the key new current material and keeps the old, as KMS rotation
// does.
func (s *Server) Rotate(arn string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rotate(s.keys[arn])
}

// CurrentMaterial returns the id of the key's current material.
func (s *Server) CurrentMaterial(arn string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keys[arn].current //nolint:nilaway // test fake: callers use only ARNs it created
}

// RemoveMaterial deletes one version of a key. Data keys wrapped with it can no
// longer be decrypted.
func (s *Server) RemoveMaterial(arn, materialID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.keys[arn].materials, materialID) //nolint:nilaway // test fake: callers use only ARNs it created
}

// Disable marks the key disabled.
func (s *Server) Disable(arn string) { s.setState(arn, stateDisabled) }

// Enable marks the key enabled.
func (s *Server) Enable(arn string) { s.setState(arn, stateEnabled) }

// ScheduleDeletion marks the key pending deletion.
func (s *Server) ScheduleDeletion(arn string) { s.setState(arn, statePendingDeletion) }

// Delete removes the key.
func (s *Server) Delete(arn string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.keys, arn)
}

// Fail makes the next n requests fail with the KMS error code. A negative n
// fails every request until Fail is called again with n == 0.
func (s *Server) Fail(code string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failCode, s.failLeft = code, n
}

// Delay holds every request for d before answering.
func (s *Server) Delay(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delay = d
}

// EchoRequestInErrors makes error messages quote the request body, to prove a
// caller does not copy service messages into its own errors.
func (s *Server) EchoRequestInErrors() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.echo = true
}

// Requests returns the calls received so far.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

func (s *Server) setState(arn string, state keyState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys[arn].state = state //nolint:nilaway // test fake: callers use only ARNs it created
}

type apiRequest struct {
	KeyID             string            `json:"KeyId"`             //nolint:tagliatelle // AWS KMS wire format.
	CiphertextBlob    []byte            `json:"CiphertextBlob"`    //nolint:tagliatelle // AWS KMS wire format.
	EncryptionContext map[string]string `json:"EncryptionContext"` //nolint:tagliatelle // AWS KMS wire format.
}

type apiError struct {
	code   string
	status int
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "TrentService.")
	var in apiRequest
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeError(w, apiError{code: "ValidationException", status: http.StatusBadRequest}, "bad body")
		return
	}

	if !s.recordAndDelay(r.Context(), op, in) {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	message := s.refusalMessage(in)
	if failure := s.injectedFailure(); failure != nil {
		writeError(w, *failure, message)
		return
	}

	var out any
	var failure *apiError
	switch op {
	case OpGenerateDataKey:
		out, failure = s.generateDataKey(in)
	case OpDecrypt:
		out, failure = s.decrypt(in)
	default:
		failure = refuse("UnsupportedOperationException")
	}
	if failure != nil {
		writeError(w, *failure, message)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// recordAndDelay records the request and holds it for the configured delay. It
// reports false when the caller gave up or the server was released first.
func (s *Server) recordAndDelay(ctx context.Context, op string, in apiRequest) bool {
	s.mu.Lock()
	s.requests = append(s.requests, Request{Operation: op, KeyID: in.KeyID, EncryptionContext: maps.Clone(in.EncryptionContext)})
	delay, released := s.delay, s.released
	s.mu.Unlock()

	if delay <= 0 {
		return true
	}
	select {
	case <-time.After(delay):
		return true
	case <-ctx.Done():
		return false
	case <-released:
		return false
	}
}

// refusalMessage is the message of a refused request. With echo on it quotes the
// request, as a service message can. The caller holds s.mu.
func (s *Server) refusalMessage(in apiRequest) string {
	if !s.echo {
		return "request refused"
	}
	raw, err := json.Marshal(in)
	if err != nil {
		raw = []byte(err.Error())
	}
	return string(raw) + " " + base64.StdEncoding.EncodeToString(in.CiphertextBlob)
}

// injectedFailure takes one of the failures the test asked for, or returns nil.
// The caller holds s.mu.
func (s *Server) injectedFailure() *apiError {
	if s.failLeft == 0 {
		return nil
	}
	if s.failLeft > 0 {
		s.failLeft--
	}
	status := http.StatusBadRequest
	if s.failCode == "KMSInternalException" || s.failCode == "DependencyTimeoutException" {
		status = http.StatusInternalServerError
	}
	return &apiError{code: s.failCode, status: status}
}

func (s *Server) usableKey(arn string) (*fakeKey, *apiError) {
	key, ok := s.keys[arn]
	switch {
	case !ok:
		return nil, refuse("NotFoundException")
	case key.state == stateDisabled:
		return nil, refuse("DisabledException")
	case key.state == statePendingDeletion:
		return nil, refuse("KMSInvalidStateException")
	default:
		return key, nil
	}
}

func (s *Server) generateDataKey(in apiRequest) (any, *apiError) {
	key, failure := s.usableKey(in.KeyID)
	if failure != nil {
		return nil, failure
	}
	plain := make([]byte, 32)
	_, _ = rand.Read(plain)
	aead := newAEAD(key.materials[key.current]) //nolint:nilaway // the key is nil only together with a failure
	nonce := make([]byte, aead.NonceSize())
	_, _ = rand.Read(nonce)

	blob := appendField(appendField(nil, in.KeyID), key.current)
	blob = append(blob, nonce...)
	blob = aead.Seal(blob, nonce, plain, contextBinding(in.KeyID, key.current, in.EncryptionContext))

	return map[string]any{
		"KeyId":          in.KeyID,
		"KeyMaterialId":  key.current,
		"Plaintext":      plain,
		"CiphertextBlob": blob,
	}, nil
}

func (s *Server) decrypt(in apiRequest) (any, *apiError) {
	arn, rest, ok := cutField(in.CiphertextBlob)
	if !ok {
		return nil, refuse("InvalidCiphertextException")
	}
	materialID, rest, ok := cutField(rest)
	if !ok {
		return nil, refuse("InvalidCiphertextException")
	}
	if in.KeyID != "" {
		if _, known := s.keys[in.KeyID]; !known {
			return nil, refuse("NotFoundException")
		}
		if in.KeyID != arn {
			return nil, refuse("IncorrectKeyException")
		}
	}
	key, failure := s.usableKey(arn)
	if failure != nil {
		return nil, failure
	}
	material, ok := key.materials[materialID]
	if !ok {
		return nil, refuse("KMSInvalidStateException")
	}
	aead := newAEAD(material)
	if len(rest) < aead.NonceSize() {
		return nil, refuse("InvalidCiphertextException")
	}
	plain, err := aead.Open(nil, rest[:aead.NonceSize()], rest[aead.NonceSize():],
		contextBinding(arn, materialID, in.EncryptionContext))
	if err != nil {
		return nil, refuse("InvalidCiphertextException")
	}
	return map[string]any{
		"KeyId":         arn,
		"KeyMaterialId": materialID,
		"Plaintext":     plain,
	}, nil
}

func refuse(code string) *apiError {
	return &apiError{code: code, status: http.StatusBadRequest}
}

func writeError(w http.ResponseWriter, failure apiError, message string) {
	writeJSON(w, failure.status, map[string]string{"__type": failure.code, "message": message})
}

// writeJSON answers in the KMS wire format. A client that went away is the only
// way the write can fail, and the fake has nobody to tell.
func writeJSON(w http.ResponseWriter, status int, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	w.WriteHeader(status)
	_, _ = w.Write(append(raw, '\n'))
}

func rotate(key *fakeKey) {
	id := randomHex(32)
	material := make([]byte, 32)
	_, _ = rand.Read(material)
	key.materials[id] = material //nolint:nilaway // test fake: callers use only ARNs it created
	key.current = id
}

func newAEAD(key []byte) cipher.AEAD {
	block, err := aes.NewCipher(key)
	if err != nil {
		panic(fmt.Sprintf("kmsfake: cipher: %v", err))
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		panic(fmt.Sprintf("kmsfake: gcm: %v", err))
	}
	return aead
}

func contextBinding(arn, materialID string, encryptionContext map[string]string) []byte {
	binding := appendField(appendField(nil, arn), materialID)
	for _, name := range slices.Sorted(maps.Keys(encryptionContext)) {
		binding = appendField(appendField(binding, name), encryptionContext[name])
	}
	return binding
}

// fieldLengthBytes is the width of the length written before each field.
const fieldLengthBytes = 4

func appendField(dst []byte, field string) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(field))) //nolint:gosec // test fake; fields are short.
	return append(dst, field...)
}

func cutField(src []byte) (field string, rest []byte, ok bool) {
	if len(src) < fieldLengthBytes {
		return "", nil, false
	}
	n := int(binary.BigEndian.Uint32(src))
	src = src[fieldLengthBytes:]
	if n < 0 || n > len(src) {
		return "", nil, false
	}
	return string(src[:n]), src[n:], true
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
