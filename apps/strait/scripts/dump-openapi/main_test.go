package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("random failed")
}

func TestExitCodeWritesDefaultOpenAPIPath_REST140(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	var gotPath string
	var gotMode fs.FileMode
	var gotBody []byte

	code := exitCode(
		nil,
		&stdout,
		&stderr,
		bytes.NewReader(bytes.Repeat([]byte{0xab}, 32)),
		func(path string, body []byte, mode fs.FileMode) error {
			gotPath = path
			gotMode = mode
			gotBody = append([]byte(nil), body...)
			return nil
		},
		func(path, jwtSigningKey string) (int, []byte) {
			require.Equal(t, publicSpecPath, path)
			require.Equal(t, "abababababababababababababababababababababababababababababababab", jwtSigningKey)
			return http.StatusOK, []byte(`{"openapi":"3.1.0"}`)
		},
	)

	require.Zero(t, code)
	require.Empty(t, stderr.String())
	require.Equal(t, "docs/openapi.json", gotPath)
	require.Equal(t, fs.FileMode(0o600), gotMode)
	require.JSONEq(t, `{"openapi":"3.1.0"}`, string(gotBody))
	require.Contains(t, stdout.String(), "wrote OpenAPI spec to docs/openapi.json")
	require.Contains(t, string(gotBody), "{\n  \"openapi\": \"3.1.0\"\n}\n")
	require.Contains(t, stdout.String(), "25 bytes")
}

func TestExitCodeUsesExplicitOutputPath(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	var gotPath string

	code := exitCode(
		[]string{"tmp/openapi.json"},
		&stdout,
		&stderr,
		bytes.NewReader(bytes.Repeat([]byte{0x01}, 32)),
		func(path string, _ []byte, _ fs.FileMode) error {
			gotPath = path
			return nil
		},
		func(string, string) (int, []byte) {
			return http.StatusOK, []byte(`{}`)
		},
	)

	require.Zero(t, code)
	require.Empty(t, stderr.String())
	require.Equal(t, "tmp/openapi.json", gotPath)
	require.Contains(t, stdout.String(), "tmp/openapi.json")
}

func TestExitCodeReportsRandomFailure(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var stderr bytes.Buffer

	code := exitCode(
		nil,
		&stdout,
		&stderr,
		failingReader{},
		func(string, []byte, fs.FileMode) error {
			require.FailNow(t, "write should not run after random failure")
			return nil
		},
		func(string, string) (int, []byte) {
			require.FailNow(t, "fetch should not run after random failure")
			return 0, nil
		},
	)

	require.Equal(t, 1, code)
	require.Empty(t, stdout.String())
	require.Contains(t, stderr.String(), "failed to generate JWT key: random failed")
}

func TestExitCodeReportsOpenAPIFetchFailure(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var stderr bytes.Buffer

	code := exitCode(
		nil,
		&stdout,
		&stderr,
		bytes.NewReader(bytes.Repeat([]byte{0x02}, 32)),
		func(string, []byte, fs.FileMode) error {
			require.FailNow(t, "write should not run after fetch failure")
			return nil
		},
		func(string, string) (int, []byte) {
			return http.StatusTeapot, []byte("route failed")
		},
	)

	require.Equal(t, 1, code)
	require.Empty(t, stdout.String())
	require.Contains(t, stderr.String(), "failed to get OpenAPI spec: status 418")
	require.Contains(t, stderr.String(), "route failed")
}

func TestExitCodeReportsWriteFailure(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var stderr bytes.Buffer

	code := exitCode(
		[]string{"out.json"},
		&stdout,
		&stderr,
		bytes.NewReader(bytes.Repeat([]byte{0x03}, 32)),
		func(string, []byte, fs.FileMode) error {
			return errors.New("disk full")
		},
		func(string, string) (int, []byte) {
			return http.StatusOK, []byte(`{"ok":true}`)
		},
	)

	require.Equal(t, 1, code)
	require.Empty(t, stdout.String())
	require.Contains(t, stderr.String(), "failed to write out.json: disk full")
}

func TestExitCodeReportsFormatFailure(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var stderr bytes.Buffer

	code := exitCode(
		nil,
		&stdout,
		&stderr,
		bytes.NewReader(bytes.Repeat([]byte{0x04}, 32)),
		func(string, []byte, fs.FileMode) error {
			require.FailNow(t, "write should not run after format failure")
			return nil
		},
		func(string, string) (int, []byte) {
			return http.StatusOK, []byte(`not json`)
		},
	)

	require.Equal(t, 1, code)
	require.Empty(t, stdout.String())
	require.Contains(t, stderr.String(), "failed to format OpenAPI spec")
}

// docsDir holds the OpenAPI files of apps/docs, which "bun run generate:openapi" writes there.
const docsDir = "../../../docs/api-reference"

// TestREST574_CommittedOpenAPISpecsMatchServer keeps the committed files from drifting
// away from the routes and types the server registers.
func TestREST574_CommittedOpenAPISpecsMatchServer(t *testing.T) {
	t.Parallel()
	for file, path := range map[string]string{"openapi.json": publicSpecPath, "instance-openapi.json": instanceSpecPath} {
		t.Run(file, func(t *testing.T) {
			t.Parallel()
			jwtKey := make([]byte, 32)
			_, err := rand.Read(jwtKey)
			require.NoError(t, err)

			status, body := fetchOpenAPISpec(path, hex.EncodeToString(jwtKey))
			require.Equal(t, http.StatusOK, status)
			want, err := formatSpec(body)
			require.NoError(t, err)

			got, err := os.ReadFile(filepath.Join(docsDir, file))
			require.NoError(t, err)
			if !bytes.Equal(want, got) {
				require.FailNow(t, "apps/docs/api-reference/"+file+" is out of date",
					"regenerate it with: cd apps/docs && bun run generate:openapi")
			}
		})
	}
}
