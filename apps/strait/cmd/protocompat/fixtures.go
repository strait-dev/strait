package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// addMissingFixtures adds the binary form of each JSON fixture of a release that has none. An
// existing one is never replaced: it is the bytes an SDK of that release sends, and later code must
// keep reading them.
func addMissingFixtures(files map[string][]byte, release string) error {
	for dir, fresh := range map[string]func() proto.Message{
		"worker": func() proto.Message { return &workerv1.WorkerMessage{} },
		"server": func() proto.Message { return &workerv1.ServerMessage{} },
	} {
		sources, err := filepath.Glob(filepath.Join(release, dir, "*.json"))
		if err != nil {
			return fmt.Errorf("list fixtures: %w", err)
		}
		for _, source := range sources {
			target := strings.TrimSuffix(source, ".json") + ".binpb"
			if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
				continue
			}
			encoded, err := encodeFixture(source, fresh())
			if err != nil {
				return fmt.Errorf("%s: %w", source, err)
			}
			files[target] = encoded
		}
	}
	return nil
}

// encodeFixture reads the JSON file into msg and returns the binary form.
func encodeFixture(source string, msg proto.Message) ([]byte, error) {
	raw, err := os.ReadFile(source)
	if err != nil {
		return nil, fmt.Errorf("read fixture: %w", err)
	}
	if err := protojson.Unmarshal(raw, msg); err != nil {
		return nil, fmt.Errorf("parse fixture: %w", err)
	}
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode fixture: %w", err)
	}
	return encoded, nil
}
