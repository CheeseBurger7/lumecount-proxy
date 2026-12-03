package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CheeseBurger7/lumecount-proxy/client"
	"github.com/CheeseBurger7/lumecount-proxy/proxy"
)

type recorder struct {
	mu     sync.Mutex
	events []client.Event
}

func (r *recorder) Record(e client.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *recorder) all() []client.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]client.Event(nil), r.events...)
}

const (
	messageStart = "event: message_start\n" +
		`data: {"type":"message_start","message":{"id":"msg_shutdown","model":"claude-test","usage":{"input_tokens":100,"output_tokens":1}}}` + "\n\n"
	messageEnd = "event: message_delta\n" +
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":40}}` + "\n\n" +
		"event: message_stop\n" + `data: {"type":"message_stop"}` + "\n\n"
)

// slowStream is a provider that sends message_start, then waits until
// release is closed (or the call is cancelled) before ending the message.
func slowStream(t *testing.T, release <-chan struct{}) *url.URL {
	t.Helper()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, messageStart)
		w.(http.Flusher).Flush()
		select {
		case <-release:
			_, _ = io.WriteString(w, messageEnd)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(up.Close)
	u, _ := url.Parse(up.URL)
	return u
}

// startProxy runs serveUntilDone with a real proxy handler and returns its
// address, the cancel that plays the role of SIGTERM, and its result.
func startProxy(t *testing.T, upstream *url.URL, rec *recorder, grace time.Duration) (string, context.CancelFunc, <-chan error, *proxy.Proxy) {
	t.Helper()
	h, err := proxy.New(proxy.Config{Upstream: upstream, Recorder: rec})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() { done <- serveUntilDone(ctx, ln, h, grace, log) }()
	return "http://" + ln.Addr().String(), cancel, done, h
}

// startCall sends a streamed Messages call and returns once message_start
// has reached the caller, with a channel that is closed when the response
// body ends.
func startCall(t *testing.T, addr string) <-chan struct{} {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, addr+"/v1/messages", strings.NewReader(`{"stream":true}`))
	req.Header.Set(proxy.TenantHeader, "tenant-a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(resp.Body)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("stream ended before message_start: %v", err)
		}
		if strings.HasPrefix(line, "data:") {
			break
		}
	}
	ended := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, br)
		_ = resp.Body.Close()
		close(ended)
	}()
	return ended
}

func wait[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not happen", what)
		var zero T
		return zero
	}
}

// A call that finishes inside the grace period is recorded in full, and
// serveUntilDone returns only after its event was handed to the recorder,
// so meter.Close sends it.
func TestShutdownWaitsForACallInsideTheGracePeriod(t *testing.T) {
	release := make(chan struct{})
	rec := &recorder{}
	addr, sigterm, done, _ := startProxy(t, slowStream(t, release), rec, 5*time.Second)

	ended := startCall(t, addr)
	sigterm()
	select {
	case err := <-done:
		t.Fatalf("serveUntilDone returned %v while a call was in flight", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	wait(t, ended, "end of the response")
	if err := wait(t, done, "serveUntilDone returning"); err != nil {
		t.Fatalf("serveUntilDone = %v, want nil", err)
	}
	evs := rec.all()
	if len(evs) != 1 || evs[0].Partial || evs[0].OutputTokens != 40 {
		t.Fatalf("events = %+v, want one complete event with 40 output tokens", evs)
	}
}

// A stream still running when the grace period ends is cut off and
// recorded as partial before serveUntilDone returns: before this
// change its event arrived after meter.Close and was dropped.
func TestShutdownCutsOffAStreamPastTheGracePeriodAndRecordsItAsPartial(t *testing.T) {
	release := make(chan struct{}) // never closed: the stream outlives the grace period
	rec := &recorder{}
	addr, sigterm, done, h := startProxy(t, slowStream(t, release), rec, 200*time.Millisecond)

	ended := startCall(t, addr)
	start := time.Now()
	sigterm()
	err := wait(t, done, "serveUntilDone returning")
	if err == nil || !strings.Contains(err.Error(), "200ms") {
		t.Fatalf("serveUntilDone = %v, want the grace period error", err)
	}
	if took := time.Since(start); took > 200*time.Millisecond+abortWait {
		t.Fatalf("serveUntilDone took %s", took)
	}
	// Checked right after the return: the event must already be queued.
	evs := rec.all()
	if len(evs) != 1 {
		t.Fatalf("events = %+v, want one", evs)
	}
	ev := evs[0]
	if !ev.Partial || ev.EventID != "msg_shutdown" || ev.InputTokens != 100 || ev.OutputTokens != 1 {
		t.Fatalf("event = %+v, want a partial event with the message_start counts", ev)
	}
	if s := h.Stats(); s.Recorded != 1 || s.Partial != 1 {
		t.Fatalf("stats = %+v", s)
	}
	wait(t, ended, "the caller's stream being closed")
}

// After the grace period no new call is accepted: the listener is closed.
func TestShutdownRefusesNewCalls(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	rec := &recorder{}
	addr, sigterm, done, _ := startProxy(t, slowStream(t, release), rec, 5*time.Second)

	startCall(t, addr) // keeps the proxy in its grace period
	sigterm()
	deadline := time.Now().Add(2 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", strings.TrimPrefix(addr, "http://"), 100*time.Millisecond)
		if err != nil {
			break
		}
		_ = c.Close()
		if time.Now().After(deadline) {
			t.Fatal("the listener still accepts connections after SIGTERM")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case err := <-done:
		t.Fatalf("serveUntilDone returned %v with a call in flight", err)
	default:
	}
}

func TestServeUntilDoneReturnsAListenerFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = ln.Close()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	err = serveUntilDone(context.Background(), ln, http.NotFoundHandler(), time.Second, log)
	if err == nil {
		t.Fatal("serveUntilDone = nil on a closed listener")
	}
}

func TestLoadConfigShutdownGrace(t *testing.T) {
	base := func(v string) map[string]string {
		m := map[string]string{"METER_ENDPOINT": "https://meter.example.com", "METER_INGEST_KEY": "lum_ingest_abc"}
		if v != "" {
			m["PROXY_SHUTDOWN_GRACE"] = v
		}
		return m
	}
	for value, want := range map[string]time.Duration{"": 15 * time.Second, "10m": 10 * time.Minute, "90s": 90 * time.Second} {
		cfg, err := loadConfig(env(base(value)))
		if err != nil {
			t.Fatalf("%q: loadConfig: %v", value, err)
		}
		if cfg.shutdownGrace != want {
			t.Errorf("%q: grace = %s, want %s", value, cfg.shutdownGrace, want)
		}
	}
	for _, bad := range []string{"15", "soon", "0s", "-1m"} {
		_, err := loadConfig(env(base(bad)))
		if err == nil || !strings.Contains(err.Error(), "PROXY_SHUTDOWN_GRACE") {
			t.Errorf("%q: err = %v, want it to name PROXY_SHUTDOWN_GRACE", bad, err)
		}
		if err != nil && strings.Contains(err.Error(), fmt.Sprintf("%q", bad)) {
			t.Errorf("%q: the error repeats the value", bad)
		}
	}
}
