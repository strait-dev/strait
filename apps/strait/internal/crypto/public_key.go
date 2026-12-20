package crypto

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"
)

const minSigningKeyBits = 2048

// ParsePublicKeyPEM reads a public key in PEM form. It takes the kinds that a key set may publish: RSA of at least 2048
// bits, P-256 and Ed25519. A key on one line with \n in place of line breaks is read too, as an environment file
// often holds it.
func ParsePublicKeyPEM(text string) (crypto.PublicKey, error) {
	block, _ := pem.Decode([]byte(strings.ReplaceAll(strings.TrimSpace(text), `\n`, "\n")))
	if block == nil || block.Type != "PUBLIC KEY" {
		return nil, errors.New("must be a PUBLIC KEY in PEM form")
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse public key: %w", err)
	}
	switch key := key.(type) {
	case *rsa.PublicKey:
		if key.N.BitLen() < minSigningKeyBits {
			return nil, errors.New("rsa key is shorter than 2048 bits")
		}
	case *ecdsa.PublicKey:
		if key.Curve != elliptic.P256() {
			return nil, errors.New("ec key must be on P-256")
		}
	case ed25519.PublicKey:
	default:
		return nil, fmt.Errorf("unsupported key type %T", key)
	}
	return key, nil
}
