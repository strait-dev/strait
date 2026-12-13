package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// machine is where the server under test, its Postgres and its Redis run: this one, or another one
// reached over ssh. The load generator and the customer endpoint always run here, so a server on
// another machine has its CPU to itself.
type machine struct {
	// SSH is the destination ssh takes, user@address. Empty means this machine.
	SSH string
	// Cores is how many CPUs it has.
	Cores int
	// Addr is the address the generator reaches the server at, and Self the one the server reaches
	// the generator's endpoint at.
	Addr string
	Self string
}

const loopback = "127.0.0.1"

// serverMachine is the machine of every server of this run. The flags set it once, before anything starts.
var serverMachine = machine{Cores: runtime.NumCPU(), Addr: loopback, Self: loopback}

// remoteMachine is the machine of an ssh destination such as user@10.99.0.2. Its user must be able to
// run docker, and the binaries under test must lie at the same path as here.
func remoteMachine(ctx context.Context, destination string) (machine, error) {
	_, addr, ok := strings.Cut(destination, "@")
	if !ok || net.ParseIP(addr) == nil {
		return machine{}, fmt.Errorf("%q is not user@address", destination)
	}
	// No packet leaves: the dial only asks which address of this machine faces the other one.
	conn, err := (&net.Dialer{}).DialContext(ctx, "udp", net.JoinHostPort(addr, "9"))
	if err != nil {
		return machine{}, fmt.Errorf("find the address that faces %s: %w", addr, err)
	}
	defer conn.Close()
	self, _, err := net.SplitHostPort(conn.LocalAddr().String())
	if err != nil {
		return machine{}, fmt.Errorf("find the address that faces %s: %w", addr, err)
	}
	m := machine{SSH: destination, Addr: addr, Self: self}
	text, err := m.output(ctx, "nproc")
	if err != nil {
		return machine{}, err
	}
	if m.Cores, err = strconv.Atoi(strings.TrimSpace(text)); err != nil {
		return machine{}, fmt.Errorf("count the CPUs of %s: %w", addr, err)
	}
	return m, nil
}

func (m machine) remote() bool { return m.SSH != "" }

// command runs a program on the machine. One ssh connection serves every command.
func (m machine) command(ctx context.Context, name string, args ...string) *exec.Cmd {
	if !m.remote() {
		return exec.CommandContext(ctx, name, args...) // #nosec G702 -- the operator of this load tool names the machine and the program
	}
	words := make([]string, 0, len(args)+1)
	for _, word := range append([]string{name}, args...) {
		words = append(words, shellQuote(word))
	}
	// #nosec G702 -- the operator names the machine, and every word is quoted for its shell.
	return exec.CommandContext(ctx, "ssh", "-o", "BatchMode=yes", "-o", "ControlMaster=auto", "-o", "ControlPersist=60",
		"-o", "ControlPath=~/.ssh/sysbench-%C", m.SSH, "--", strings.Join(words, " "))
}

// output runs a program on the machine and returns what it wrote.
func (m machine) output(ctx context.Context, name string, args ...string) (string, error) {
	cmd := m.command(ctx, name, args...)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(errOut.String()))
	}
	return out.String(), nil
}

// readFile returns a small file of the machine, such as one under /proc, or nothing when it cannot be read.
func (m machine) readFile(path string) string {
	ctx, cancel := context.WithTimeout(context.Background(), remoteReadTimeout)
	defer cancel()
	text, err := m.output(ctx, "cat", path)
	if err != nil {
		return ""
	}
	return text
}

// remoteReadTimeout bounds one read of a counter.
const remoteReadTimeout = 10 * time.Second

func shellQuote(word string) string {
	return "'" + strings.ReplaceAll(word, "'", `'\''`) + "'"
}

// remotePorts are the ports the processes on another machine take, in turn. They are below the range
// Linux gives to outgoing connections, so nothing but a process an earlier run left behind holds one.
var remotePorts atomic.Int64

const firstRemotePort = 21000

// freePort finds a port for a process on the machine.
func (m machine) freePort() (int, error) {
	if m.remote() {
		return firstRemotePort + int(remotePorts.Add(1)), nil
	}
	return freePort()
}

// cpuReading is the time the CPUs of a machine have spent, since it started. stolen is the time the
// host gave to other virtual machines while this one had work to do.
type cpuReading struct {
	busy, stolen, total float64
}

// cpu reads how busy the machine is, with whatever runs on it.
func (m machine) cpu() cpuReading { return parseCPULine(m.readFile("/proc/stat")) }

// parseCPULine reads the first line of /proc/stat: user, nice, system, idle, iowait, irq, softirq, steal.
func parseCPULine(stat string) cpuReading {
	line, _, _ := strings.Cut(stat, "\n")
	fields := strings.Fields(line)
	if len(fields) < 9 || fields[0] != "cpu" {
		return cpuReading{}
	}
	var r cpuReading
	for i, text := range fields[1:9] {
		ticks, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return cpuReading{}
		}
		r.total += ticks
		switch i {
		case 3, 4:
		case 7:
			r.stolen += ticks
		default:
			r.busy += ticks
		}
	}
	return r
}

// busyPct is the share of the machine's CPU time that was used between two readings.
func (r cpuReading) busyPct(since cpuReading) float64 {
	if r.total <= since.total {
		return 0
	}
	return 100 * (r.busy - since.busy) / (r.total - since.total)
}

// stolenPct is the share the host took between two readings.
func (r cpuReading) stolenPct(since cpuReading) float64 {
	if r.total <= since.total {
		return 0
	}
	return 100 * (r.stolen - since.stolen) / (r.total - since.total)
}

// clockOffset is how far the clock of the database is ahead of this machine's, from the quickest of
// a few round trips. Stages that run from one clock to the other are wrong by it.
func clockOffset(ctx context.Context, conn *pgx.Conn) (time.Duration, error) {
	const tries = 15
	best, offset := time.Hour, time.Duration(0)
	for range tries {
		var there time.Time
		began := time.Now()
		if err := conn.QueryRow(ctx, statementMarker+` SELECT clock_timestamp()`).Scan(&there); err != nil {
			return 0, fmt.Errorf("read the clock of the database: %w", err)
		}
		if took := time.Since(began); took < best {
			best, offset = took, there.Sub(began.Add(took/2))
		}
	}
	if best == time.Hour {
		return 0, errors.New("the clock of the database was never read")
	}
	return offset, nil
}
