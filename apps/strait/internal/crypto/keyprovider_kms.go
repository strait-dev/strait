package crypto

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	kmstypes "github.com/aws/aws-sdk-go-v2/service/kms/types"
	"github.com/aws/smithy-go"
)

// KMSKeyProviderName is the Name of the AWS KMS adapter.
const KMSKeyProviderName = "aws-kms"

const (
	kmsContextProject     = "strait:project_id"
	kmsContextEnvironment = "strait:environment_id"
)

var (
	errKMSNoDefaultKey = errors.New("crypto: aws kms needs a default key id")
	errKMSNoRegion     = errors.New("crypto: aws kms needs a region; set AWS_REGION")
)

// KMSAPI is the part of the AWS KMS client the adapter calls.
type KMSAPI interface {
	GenerateDataKey(ctx context.Context, in *kms.GenerateDataKeyInput, opts ...func(*kms.Options)) (*kms.GenerateDataKeyOutput, error)
	Decrypt(ctx context.Context, in *kms.DecryptInput, opts ...func(*kms.Options)) (*kms.DecryptOutput, error)
}

var _ KMSAPI = (*kms.Client)(nil)

// KMSKeys says which KMS key wraps the data keys of an environment.
type KMSKeys struct {
	// Default wraps data keys for every environment that has no entry of its
	// own, and for project-wide values.
	Default string
	// ByEnvironment maps an environment id to its KMS key id, ARN or alias.
	ByEnvironment map[string]string
}

func (k KMSKeys) forScope(scope KeyScope) string {
	if id, ok := k.ByEnvironment[scope.EnvironmentID]; ok && scope.EnvironmentID != "" {
		return id
	}
	return k.Default
}

// KMSKeyProvider wraps data keys with AWS KMS. The encryption context carries
// the project and environment ids, so KMS refuses to unwrap a data key under
// another scope and records both ids in its audit log.
type KMSKeyProvider struct {
	client KMSAPI
	keys   KMSKeys
}

var _ KeyProvider = (*KMSKeyProvider)(nil)

// NewKMSClient builds a KMS client from the standard AWS configuration chain
// (environment, shared config, task or instance role). The SDK's own retries are
// off so that the caller's backoff is the only one.
func NewKMSClient(ctx context.Context) (*kms.Client, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRetryer(func() aws.Retryer {
		return aws.NopRetryer{}
	}))
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}
	if cfg.Region == "" {
		return nil, errKMSNoRegion
	}
	return kms.NewFromConfig(cfg), nil
}

// NewKMSKeyProvider returns an adapter over client.
func NewKMSKeyProvider(client KMSAPI, keys KMSKeys) (*KMSKeyProvider, error) {
	if keys.Default == "" {
		return nil, errKMSNoDefaultKey
	}
	return &KMSKeyProvider{
		client: client,
		keys:   KMSKeys{Default: keys.Default, ByEnvironment: maps.Clone(keys.ByEnvironment)},
	}, nil
}

// Name returns "aws-kms".
func (*KMSKeyProvider) Name() string { return KMSKeyProviderName }

// NewDataKey asks KMS for a data key wrapped by the environment's key. The
// version is the id of the key material KMS used, which changes when the key
// rotates; it falls back to the key ARN when KMS does not report one.
func (p *KMSKeyProvider) NewDataKey(ctx context.Context, scope KeyScope) (DataKey, error) {
	if err := scope.Validate(); err != nil {
		return DataKey{}, err
	}
	out, err := p.client.GenerateDataKey(ctx, &kms.GenerateDataKeyInput{
		KeyId:             aws.String(p.keys.forScope(scope)),
		KeySpec:           kmstypes.DataKeySpecAes256,
		EncryptionContext: kmsEncryptionContext(scope),
	})
	if err != nil {
		return DataKey{}, classifyKMSError(ctx, kmsGenerate, err)
	}
	defer clear(out.Plaintext)

	keyID := aws.ToString(out.KeyId)
	if len(out.Plaintext) != DataKeySize || len(out.CiphertextBlob) == 0 || keyID == "" {
		return DataKey{}, fmt.Errorf("%w: kms returned an incomplete data key", ErrKeyStoreUnavailable)
	}
	version := aws.ToString(out.KeyMaterialId)
	if version == "" {
		version = keyID
	}
	return DataKey{
		Plaintext: NewSecret(out.Plaintext),
		Wrapped: WrappedKey{
			Provider:   KMSKeyProviderName,
			KeyID:      keyID,
			KeyVersion: version,
			Blob:       append([]byte(nil), out.CiphertextBlob...),
		},
	}, nil
}

// UnwrapDataKey decrypts wrapped with the key that wrapped it, which need not be
// the key currently configured for the environment.
func (p *KMSKeyProvider) UnwrapDataKey(ctx context.Context, scope KeyScope, wrapped WrappedKey) (Secret, error) {
	if err := scope.Validate(); err != nil {
		return Secret{}, err
	}
	if wrapped.Provider != KMSKeyProviderName {
		return Secret{}, ErrForeignWrappedKey
	}
	if wrapped.KeyID == "" || len(wrapped.Blob) == 0 {
		return Secret{}, ErrWrappedKeyInvalid
	}
	out, err := p.client.Decrypt(ctx, &kms.DecryptInput{
		KeyId:             aws.String(wrapped.KeyID),
		CiphertextBlob:    wrapped.Blob,
		EncryptionContext: kmsEncryptionContext(scope),
	})
	if err != nil {
		return Secret{}, classifyKMSError(ctx, kmsDecrypt, err)
	}
	defer clear(out.Plaintext)
	if len(out.Plaintext) != DataKeySize {
		return Secret{}, ErrWrappedKeyInvalid
	}
	return NewSecret(out.Plaintext), nil
}

func kmsEncryptionContext(scope KeyScope) map[string]string {
	encryptionContext := map[string]string{kmsContextProject: scope.ProjectID}
	if scope.EnvironmentID != "" {
		encryptionContext[kmsContextEnvironment] = scope.EnvironmentID
	}
	return encryptionContext
}

type kmsOperation string

const (
	kmsGenerate kmsOperation = "GenerateDataKey"
	kmsDecrypt  kmsOperation = "Decrypt"
)

// classifyKMSError turns an SDK error into the provider's typed errors. Only the
// error code is kept: SDK and service messages can quote the request or the
// response, which for these operations holds key material.
func classifyKMSError(ctx context.Context, op kmsOperation, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return fmt.Errorf("kms %s: %w: %w", op, ErrKeyStoreTimeout, ctxErr)
		}
		return fmt.Errorf("kms %s: %w", op, ctxErr)
	}

	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return fmt.Errorf("kms %s: %w", op, ErrKeyStoreUnavailable)
	}
	code := apiErr.ErrorCode()
	wrap := func(kind error) error {
		return fmt.Errorf("kms %s: %w (%s)", op, kind, code)
	}

	switch code {
	case "DisabledException":
		return wrap(ErrKeyDisabled)
	case "NotFoundException", "KMSInvalidStateException":
		if op == kmsDecrypt {
			return fmt.Errorf("kms %s: %w: %w (%s)", op, ErrKeyDeleted, ErrKeyVersionUnavailable, code)
		}
		return wrap(ErrKeyDeleted)
	case "ThrottlingException", "LimitExceededException", "RequestLimitExceeded", "TooManyRequestsException":
		return wrap(ErrKeyStoreThrottled)
	case "AccessDeniedException", "UnrecognizedClientException", "InvalidSignatureException", "ExpiredTokenException":
		return wrap(ErrKeyAccessDenied)
	case "InvalidCiphertextException", "IncorrectKeyException":
		return wrap(ErrWrappedKeyInvalid)
	case "ValidationException", "InvalidArnException":
		// On decrypt the key id and blob come from storage, so a rejected
		// request means they were changed.
		if op == kmsDecrypt {
			return wrap(ErrWrappedKeyInvalid)
		}
		return wrap(ErrKeyStoreUnavailable)
	default:
		return wrap(ErrKeyStoreUnavailable)
	}
}
