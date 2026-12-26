package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"

	"strait/internal/config"
	"strait/internal/rest"
)

// dump-openapi creates a minimal API server to trigger Huma's OpenAPI spec
// generation, then writes the JSON spec to the given output path.
// Usage: go run ./scripts/dump-openapi [output-path [instance-output-path]].
// Default output: docs/openapi.json. The document of the instance routes is written only when its path is given.
//
// The spec is written indented with a trailing newline so the committed copy
// in apps/docs/api-reference diffs line by line. A test in this
// package fails when that copy no longer matches what the server generates.
func main() {
	os.Exit(exitCode(os.Args[1:], os.Stdout, os.Stderr, rand.Reader, os.WriteFile, fetchOpenAPISpec))
}

type writeFileFunc func(string, []byte, fs.FileMode) error

type fetchOpenAPISpecFunc func(path, jwtSigningKey string) (int, []byte)

func exitCode(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	random io.Reader,
	writeFile writeFileFunc,
	fetchSpec fetchOpenAPISpecFunc,
) int {
	output := "docs/openapi.json"
	if len(args) > 0 {
		output = args[0]
	}
	documents := []struct{ path, output string }{{publicSpecPath, output}}
	if len(args) > 1 {
		documents = append(documents, struct{ path, output string }{instanceSpecPath, args[1]})
	}

	jwtKey := make([]byte, 32)
	if _, err := io.ReadFull(random, jwtKey); err != nil {
		fmt.Fprintf(stderr, "failed to generate JWT key: %v\n", err)
		return 1
	}

	for _, doc := range documents {
		status, body := fetchSpec(doc.path, hex.EncodeToString(jwtKey))
		if status != http.StatusOK {
			fmt.Fprintf(stderr, "failed to get OpenAPI spec: status %d\n%s\n", status, string(body))
			return 1
		}

		body, err := formatSpec(body)
		if err != nil {
			fmt.Fprintf(stderr, "failed to format OpenAPI spec: %v\n", err)
			return 1
		}

		if err := writeFile(doc.output, body, 0o600); err != nil {
			fmt.Fprintf(stderr, "failed to write %s: %v\n", doc.output, err)
			return 1
		}
		fmt.Fprintf(stdout, "wrote OpenAPI spec to %s (%d bytes)\n", doc.output, len(body))
	}
	return 0
}

// formatSpec indents the spec JSON and ends it with a newline. Huma emits map
// keys in sorted order, so the result is stable for an unchanged spec.
func formatSpec(body []byte) ([]byte, error) {
	var out bytes.Buffer
	if err := json.Indent(&out, body, "", "  "); err != nil {
		return nil, fmt.Errorf("indent OpenAPI spec: %w", err)
	}
	out.WriteByte('\n')
	return out.Bytes(), nil
}

// The paths of the two documents of the server. Only the internal secret reads the second.
const (
	publicSpecPath   = "/reference/openapi.json"
	instanceSpecPath = "/reference/instance-openapi.json"

	placeholderSecret = "dump-openapi-placeholder"
)

func fetchOpenAPISpec(path, jwtSigningKey string) (status int, body []byte) {
	srv := rest.NewServer(rest.ServerDeps{
		Config: &config.Config{
			InternalSecret:      placeholderSecret,
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       jwtSigningKey,
		},
		Store: nil,
		Queue: nil,
	})
	defer srv.Close()

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, http.NoBody)
	r.Header.Set("X-Internal-Secret", placeholderSecret)
	srv.ServeHTTP(w, r)
	return w.Code, w.Body.Bytes()
}
