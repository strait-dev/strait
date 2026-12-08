package diag

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Profile is one pprof capture of the server.
type Profile struct {
	// Name is "cpu", "allocs", "mutex", "block" or "goroutine".
	Name string `json:"name"`
	// Data is the gzipped protobuf the server sent. It is written next to the
	// report and left out of the JSON.
	Data []byte `json:"-"`
	// Top is the head of `go tool pprof -top`, when go is on the PATH.
	Top string `json:"top,omitempty"`
}

// The profiling routes allow 30 requests a minute per client; a window takes
// five, so a 429 means another client is using the budget and waiting is right.
const (
	profileRetries     = 6
	profileRetryWait   = 2 * time.Second
	profileFetchMargin = 30 * time.Second
)

var instantProfiles = []string{"allocs", "mutex", "block", "goroutine"}

type profiler struct {
	cfg    Config
	client *http.Client
	cancel context.CancelFunc
	// retryWait is the pause before the first retry; each retry waits one more.
	retryWait time.Duration

	wg  sync.WaitGroup
	mu  sync.Mutex
	cpu *Profile
	err []string
}

func startProfiler(ctx context.Context, cfg Config) *profiler {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	p := &profiler{
		cfg:    cfg,
		client: &http.Client{Timeout: time.Duration(cfg.CPUSeconds)*time.Second + profileFetchMargin},
		cancel: cancel, retryWait: profileRetryWait,
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		select {
		case <-ctx.Done():
			return
		case <-time.After(cfg.CPUDelay):
		}
		data, err := p.fetch(ctx, "profile?seconds="+strconv.Itoa(cfg.CPUSeconds))
		p.mu.Lock()
		defer p.mu.Unlock()
		if err != nil {
			p.err = append(p.err, "profile cpu: "+err.Error())
			return
		}
		p.cpu = &Profile{Name: "cpu", Data: data}
	}()
	return p
}

// finish waits for the CPU profile, which runs at most CPUSeconds past its
// start, takes the instant profiles and lists the functions of each.
func (p *profiler) finish(ctx context.Context, notes []string) ([]Profile, []string) {
	// The CPU capture may still be running when the window closes; let it end,
	// because cutting it short would lose the profile.
	p.wg.Wait()
	p.cancel()
	var out []Profile
	p.mu.Lock()
	if p.cpu != nil {
		out = append(out, *p.cpu)
	}
	notes = append(notes, p.err...)
	p.mu.Unlock()
	for _, name := range instantProfiles {
		data, err := p.fetch(ctx, name)
		if err != nil {
			notes = append(notes, "profile "+name+": "+err.Error())
			continue
		}
		out = append(out, Profile{Name: name, Data: data})
	}
	for i := range out {
		out[i].Top = topFunctions(ctx, out[i], p.cfg.TopFunctions)
	}
	return out, notes
}

// fetch gets /debug/pprof/<path>, retrying a throttled (429) or briefly
// unavailable (503) answer.
func (p *profiler) fetch(ctx context.Context, path string) ([]byte, error) {
	url := strings.TrimRight(p.cfg.PprofURL, "/") + "/debug/pprof/" + path
	var last error
	for attempt := range profileRetries {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(p.retryWait * time.Duration(attempt)):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, fmt.Errorf("build request: %w", err)
		}
		req.Header.Set("X-Internal-Secret", p.cfg.PprofSecret)
		resp, err := p.client.Do(req)
		if err != nil {
			last = err
			continue
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		_ = resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusOK && readErr == nil:
			return body, nil
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable:
			last = fmt.Errorf("status %d", resp.StatusCode)
		case resp.StatusCode == http.StatusOK:
			last = readErr
		default:
			return nil, fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(body[:min(len(body), 200)])))
		}
	}
	if last == nil {
		last = errors.New("no attempt")
	}
	return nil, last
}

// topFunctions runs `go tool pprof -top` over a profile through a temporary
// file; it returns the empty string when go is not available.
func topFunctions(ctx context.Context, p Profile, n int) string {
	goBin, err := exec.LookPath("go")
	if err != nil || len(p.Data) == 0 {
		return ""
	}
	tmp, err := writeTemp(p.Name, p.Data)
	if err != nil {
		return ""
	}
	defer removeTemp(tmp)
	args := []string{"tool", "pprof", "-top", "-nodecount=" + strconv.Itoa(n)}
	switch p.Name {
	case "allocs":
		args = append(args, "-sample_index=alloc_space")
	case "goroutine":
		return ""
	}
	args = append(args, tmp)
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, goBin, args...).CombinedOutput()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}
