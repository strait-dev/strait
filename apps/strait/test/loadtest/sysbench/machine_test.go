package main

import (
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMachineCommand(t *testing.T) {
	t.Parallel()

	t.Run("LOAD-039 a command for another machine is one ssh argument its shell reads back", func(t *testing.T) {
		t.Parallel()

		cmd := machine{SSH: "bench@10.99.0.1"}.command(t.Context(), "printf", "%s|", "two words", "it's", "$HOME")

		assert.Equal(t, "ssh", cmd.Args[0])
		assert.Equal(t, "bench@10.99.0.1", cmd.Args[len(cmd.Args)-3])
		out, err := exec.CommandContext(t.Context(), "sh", "-c", cmd.Args[len(cmd.Args)-1]).Output()
		require.NoError(t, err)
		assert.Equal(t, "two words|it's|$HOME|", string(out))
	})

	t.Run("LOAD-039 a command for this machine runs as it is", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, []string{"docker", "ps"}, machine{}.command(t.Context(), "docker", "ps").Args)
	})

	for name, destination := range map[string]string{
		"no user":     "10.99.0.1",
		"a host name": "bench@server",
	} {
		t.Run("LOAD-039 refuses a server host with "+name, func(t *testing.T) {
			t.Parallel()

			_, err := remoteMachine(t.Context(), destination)

			assert.Error(t, err)
		})
	}
}

func TestCPUReading(t *testing.T) {
	t.Parallel()

	first := parseCPULine("cpu  100 0 50 800 50 0 0 0 0 0\ncpu0 1 1 1 1 1 1 1 1 1 1\n")
	second := parseCPULine("cpu  150 0 70 810 60 0 0 10 0 0\n")

	assert.InDelta(t, 70, second.busyPct(first), 0.001, "70 of the 100 ticks between them were not idle, waiting for a disk or taken by the host")
	assert.InDelta(t, 10, second.stolenPct(first), 0.001)
	assert.Zero(t, second.busyPct(second))
	assert.Zero(t, second.stolenPct(second))
	assert.Equal(t, cpuReading{}, parseCPULine(""), "a machine that cannot be read is not busy")
}

func TestRobbedStep(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		held   bool
		stolen float64
		robbed bool
	}{
		{name: "a step that broke while the host took CPU", stolen: 30, robbed: true},
		{name: "a step that held although the host took CPU", held: true, stolen: 30},
		{name: "a step that broke on a quiet host", stolen: 1},
	} {
		t.Run("LOAD-039 "+tt.name, func(t *testing.T) {
			t.Parallel()

			step := stepOut{Held: tt.held, Cost: cost{BoxStolenPct: tt.stolen}}

			assert.Equal(t, tt.robbed, step.robbed())
		})
	}
}

func TestParseProcessCounters(t *testing.T) {
	t.Parallel()

	fields := make([]string, 20)
	for i := range fields {
		fields[i] = strconv.Itoa(i)
	}

	assert.Equal(t, 230*time.Millisecond, parseProcessCPU("7 (a name) with) "+strings.Join(fields, " ")))
	assert.Zero(t, parseProcessCPU(""), "a process that ended")
	assert.Equal(t, int64(2048), parseRSSKB("Name:\tstrait\nVmRSS:\t    2048 kB\n"))
}

func TestScaleOf(t *testing.T) {
	t.Parallel()

	shapes := byLabel[topology]{parse: parseTopology}
	settings := byLabel[map[string]string]{parse: parseSetting, add: addSettings}
	require.NoError(t, shapes.Set("split:api=1,engine=2"))
	require.NoError(t, settings.Set("split:DB_MAX_CONNS=20"))
	require.NoError(t, settings.Set("split:LOG_LEVEL=info"))
	sc := scale{TopologyOf: shapes.values, EnvOf: settings.values, Env: map[string]string{"DB_MAX_CONNS": "100", "PORT_HTTP": "1"}}

	t.Run("LOAD-039 one binary can have a topology and settings of its own", func(t *testing.T) {
		t.Parallel()

		got := sc.of("split")

		assert.Equal(t, "api=1,engine=2", got.topology().String())
		assert.Equal(t, map[string]string{"DB_MAX_CONNS": "20", "LOG_LEVEL": "info", "PORT_HTTP": "1"}, got.Env)
	})

	t.Run("LOAD-039 the others keep what the run gives every binary", func(t *testing.T) {
		t.Parallel()

		got := sc.of("one")

		assert.Equal(t, "all=1", got.topology().String())
		assert.Equal(t, map[string]string{"DB_MAX_CONNS": "100", "PORT_HTTP": "1"}, got.Env)
	})

	for name, text := range map[string]string{
		"no label": "api=1,engine=1", "a second topology": "split:api=1,engine=1", "a topology that is none": "other:api",
	} {
		t.Run("LOAD-039 refuses "+name, func(t *testing.T) {
			t.Parallel()

			again := byLabel[topology]{parse: parseTopology, values: map[string]topology{"split": singleProcess}}

			assert.Error(t, again.Set(text))
		})
	}
}
