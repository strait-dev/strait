package protocol

import (
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// SDK-155: an SDK row of releases.json needs a committed passing result for its pair.
func TestSDK155CheckSDKResults(t *testing.T) {
	t.Parallel()
	list, err := ParseReleaseList([]byte(`{"protocol": ["1.0"], "sdks": [{"sdk": "@strait/ts", "version": "0.7.0", "protocol": "1.0"}]}`))
	require.NoError(t, err)
	result := func(version, worker string, passed bool) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(`{"sdk": "@strait/ts", "version": "` + version + `", "strait_commit": "abc",
			"at": "2026-12-21T00:00:00Z", "protocols": {"worker": [` + worker + `], "workflow": ["1.0"]},
			"passed": ` + map[bool]string{true: "true", false: "false"}[passed] + `,
			"cases": [{"release": "1.0", "deployment": "one process", "mode": "worker", "name": "x", "passed": ` +
			map[bool]string{true: "true", false: "false"}[passed] + `}]}`)}
	}
	assert.NoError(t, CheckSDKResults(list, fstest.MapFS{"strait-ts-0.7.0.json": result("0.7.0", `"1.0"`, true)}))
	for name, dir := range map[string]fstest.MapFS{
		"no result":                    {},
		"a result of another version":  {"strait-ts-0.6.0.json": result("0.6.0", `"1.0"`, true)},
		"a failed result":              {"strait-ts-0.7.0.json": result("0.7.0", "", false)},
		"a result of another protocol": {"strait-ts-0.7.0.json": result("0.7.0", `"1.1"`, true)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.ErrorIs(t, CheckSDKResults(list, dir), ErrResultUntested)
		})
	}
	_, err = ParseConformanceResult([]byte(`{"sdk": "@strait/ts", "version": "0.7.0", "passed": true,
		"cases": [{"name": "x", "passed": false}]}`))
	assert.Error(t, err, "a result that passed with a failed case does not parse")
}
