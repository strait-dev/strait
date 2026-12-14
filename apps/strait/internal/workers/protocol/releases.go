package protocol

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
)

//go:embed releases.json
var releasesJSON []byte

// SDKRelease is one SDK release and the protocol version it speaks.
type SDKRelease struct {
	// SDK is the package name, such as @strait/ts.
	SDK string
	// Version is the first release of the SDK with this protocol version.
	Version  string
	Protocol Version
}

// ReleaseList is releases.json: every protocol release, and the SDK releases that speak one.
type ReleaseList struct {
	Protocol Releases
	SDKs     []SDKRelease
}

var (
	errIncompleteSDK       = errors.New("sdk release needs a name and a version")
	errUnreleasedVersion   = errors.New("sdk release names a protocol version that is not released")
	errTrailingReleaseData = errors.New("data after the release list")
)

// current is read at package load, so a bad release list stops the process before a worker connects.
var current = mustReleaseList(releasesJSON)

// Current returns the release list this server was built with. It is the one support table: the
// gateway, the conformance suite and the documentation all read it.
func Current() ReleaseList { return current }

func mustReleaseList(raw []byte) ReleaseList {
	list, err := ParseReleaseList(raw)
	if err != nil {
		panic("protocol: releases.json: " + err.Error())
	}
	return list
}

// ParseReleaseList reads a release list in the form of releases.json.
func ParseReleaseList(raw []byte) (ReleaseList, error) {
	var file struct {
		Protocol []string `json:"protocol"`
		SDKs     []struct {
			SDK      string `json:"sdk"`
			Version  string `json:"version"`
			Protocol string `json:"protocol"`
		} `json:"sdks"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&file); err != nil {
		return ReleaseList{}, fmt.Errorf("decode release list: %w", err)
	}
	if decoder.More() {
		return ReleaseList{}, errTrailingReleaseData
	}

	released := make(map[Version]bool, len(file.Protocol))
	versions := make([]Version, len(file.Protocol))
	for i, text := range file.Protocol {
		version, err := ParseVersion(text)
		if err != nil {
			return ReleaseList{}, fmt.Errorf("protocol release %q: %w", text, err)
		}
		versions[i], released[version] = version, true
	}
	releases, err := NewReleases(versions...)
	if err != nil {
		return ReleaseList{}, err
	}

	list := ReleaseList{Protocol: releases, SDKs: make([]SDKRelease, len(file.SDKs))}
	for i, sdk := range file.SDKs {
		if sdk.SDK == "" || sdk.Version == "" {
			return ReleaseList{}, errIncompleteSDK
		}
		version, err := ParseVersion(sdk.Protocol)
		if err != nil {
			return ReleaseList{}, fmt.Errorf("sdk %s %s: %w", sdk.SDK, sdk.Version, err)
		}
		if !released[version] {
			return ReleaseList{}, fmt.Errorf("sdk %s %s: %w: %s", sdk.SDK, sdk.Version, errUnreleasedVersion, version)
		}
		list.SDKs[i] = SDKRelease{SDK: sdk.SDK, Version: sdk.Version, Protocol: version}
	}
	return list, nil
}
