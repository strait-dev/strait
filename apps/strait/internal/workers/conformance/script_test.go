package conformance

import (
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/workers/protocol"
)

const smallestSession = `{"steps": [{"server": {"task_assignment": {}}}, {"worker": {"close": {}}}]}`

func TestScripts(t *testing.T) {
	t.Parallel()
	release := func(text string) protocol.Releases {
		list, err := protocol.ParseReleaseList([]byte(`{"protocol": ` + text + `}`))
		require.NoError(t, err)
		return list.Protocol
	}

	t.Run("PROTO-047 every supported version of this release has sessions", func(t *testing.T) {
		t.Parallel()
		scripts, err := Scripts(Sessions(), protocol.Current().Protocol)
		require.NoError(t, err)
		assert.NotEmpty(t, scripts)
	})

	t.Run("PROTO-047 the sessions of a version run for that version only, and only while it is supported", func(t *testing.T) {
		t.Parallel()
		sessions := fstest.MapFS{}
		for _, name := range []string{"1.0/old.json", "1.1/both.json", "1.2/both.json", "1.2/new.json", "1.2/notes.txt"} {
			sessions[name] = &fstest.MapFile{Data: []byte(smallestSession)}
		}
		scripts, err := Scripts(sessions, release(`["1.0", "1.1", "1.2"]`))
		require.NoError(t, err)
		got := make([]string, 0, len(scripts))
		for _, s := range scripts {
			got = append(got, s.Version.String()+"/"+s.Name)
		}
		assert.Equal(t, []string{"1.2/both", "1.2/new", "1.1/both"}, got)
	})

	t.Run("PROTO-047 a supported version without sessions is an error", func(t *testing.T) {
		t.Parallel()
		_, err := Scripts(Sessions(), release(`["1.0", "1.1"]`))
		require.ErrorIs(t, err, errNoSessions)
		assert.ErrorContains(t, err, "1.1")
	})

	for name, tt := range map[string]struct {
		session string
		err     string
	}{
		"a field no session has": {session: `{"step": []}`, err: "unknown field"},
		"a step of two messages": {session: `{"steps": [{"worker": {"ack": {}}, "server": {"ack": {}}}]}`, err: "step 1: " + errBadStep.Error()},
		"no assignment":          {session: `{"steps": [{"worker": {"close": {}}}]}`, err: errNoAssignment.Error()},
		"a message after the close": {
			session: `{"steps": [{"server": {"task_assignment": {}}}, {"worker": {"close": {}}}, {"server": {"drain": {}}}]}`,
			err:     errNoAssignment.Error(),
		},
		"two reconnects": {
			session: `{"steps": [{"server": {"task_assignment": {}}}, {"worker": {"reconnect": {}}}, {"worker": {"reconnect": {}}}, {"worker": {"close": {}}}]}`,
			err:     errRepeatedStep.Error(),
		},
	} {
		t.Run("PROTO-046 a session with "+name+" is refused", func(t *testing.T) {
			t.Parallel()
			_, err := Scripts(fstest.MapFS{"1.0/bad.json": &fstest.MapFile{Data: []byte(tt.session)}}, release(`["1.0"]`))
			require.ErrorContains(t, err, "session 1.0/bad.json")
			assert.ErrorContains(t, err, tt.err)
		})
	}
}

func TestRunnerWithoutAnHTTPClient(t *testing.T) {
	t.Parallel()
	_, err := (&Runner{}).Run(t.Context(), completedScript(t), ReferenceWorker)
	assert.ErrorIs(t, err, errNoHTTPClient)
}
