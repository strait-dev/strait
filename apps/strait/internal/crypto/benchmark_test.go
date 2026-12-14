package crypto

import (
	"bytes"
	"testing"
	"time"
)

const benchmarkKey = "0123456789abcdef0123456789abcdef"

func BenchmarkEncrypt(b *testing.B) {
	encryptor, err := NewEncryptor(benchmarkKey)
	if err != nil {
		b.Fatalf("NewEncryptor() error = %v", err)
	}
	payload := bytes.Repeat([]byte("a"), 1024)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		if _, err := encryptor.Encrypt(payload); err != nil {
			b.Fatalf("Encrypt() error = %v", err)
		}
	}
}

func BenchmarkDecrypt(b *testing.B) {
	encryptor, err := NewEncryptor(benchmarkKey)
	if err != nil {
		b.Fatalf("NewEncryptor() error = %v", err)
	}
	payload := bytes.Repeat([]byte("a"), 1024)
	ciphertext, err := encryptor.Encrypt(payload)
	if err != nil {
		b.Fatalf("Encrypt() error = %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		if _, err := encryptor.Decrypt(ciphertext); err != nil {
			b.Fatalf("Decrypt() error = %v", err)
		}
	}
}

func BenchmarkEncryptString(b *testing.B) {
	encryptor, err := NewEncryptor(benchmarkKey)
	if err != nil {
		b.Fatalf("NewEncryptor() error = %v", err)
	}
	plaintext := string(bytes.Repeat([]byte("a"), 1024))

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		ciphertext, err := encryptor.EncryptString(plaintext)
		if err != nil {
			b.Fatalf("EncryptString() error = %v", err)
		}
		if _, err := encryptor.DecryptString(ciphertext); err != nil {
			b.Fatalf("DecryptString() error = %v", err)
		}
	}
}

func BenchmarkKeyRotatorDecrypt_OldKeyFallback(b *testing.B) {
	primary := []byte("abcdef0123456789abcdef0123456789")
	old := []byte("0123456789abcdef0123456789abcdef")

	oldEncryptor, err := newEncryptorFromBytes(old)
	if err != nil {
		b.Fatalf("newEncryptorFromBytes(old) error = %v", err)
	}

	rotator, err := NewKeyRotator(primary, old)
	if err != nil {
		b.Fatalf("NewKeyRotator() error = %v", err)
	}

	payload := bytes.Repeat([]byte("a"), 1024)
	ciphertext, err := oldEncryptor.Encrypt(payload)
	if err != nil {
		b.Fatalf("Encrypt() error = %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		if _, err := rotator.Decrypt(ciphertext); err != nil {
			b.Fatalf("Decrypt() error = %v", err)
		}
	}
}

func BenchmarkSignRunToken(b *testing.B) {
	claims := RunTokenClaims{
		Attempt: 1, Claim: 2, AssignmentID: "task-1",
	}
	claims.Subject = "run-1"
	expiresAt := time.Now().Add(5 * time.Minute)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := SignRunToken(benchmarkKey, claims, expiresAt); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseRunToken(b *testing.B) {
	claims := RunTokenClaims{Attempt: 1, Claim: 2, AssignmentID: "task-1"}
	claims.Subject = "run-1"
	token, err := SignRunToken(benchmarkKey, claims, time.Now().Add(5*time.Minute))
	if err != nil {
		b.Fatal(err)
	}
	now := time.Now
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseRunToken(benchmarkKey, token, now); err != nil {
			b.Fatal(err)
		}
	}
}
