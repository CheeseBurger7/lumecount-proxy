package proxy_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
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

// The tests in this file run the proxy with the real client library against
// a stand-in for the metering service's batch endpoint. Contract tests
// against the service's real router run in the service's own repository.

const (
	ingestKey  = "lum_ingest_k"
	prompt     = "PROMPT-TEXT-only-the-provider-may-see-this"
	completion = "COMPLETION-TEXT-only-the-caller-may-see-this"
	apiKey     = "sk-ant-test-PROVIDER-KEY"
	response   = `{"id":"msg_e2e","type":"message","role":"assistant","model":"claude-opus-5-5",` +
		`"content":[{"type":"text","text":"` + completion + `"}],"stop_reason":"end_turn",` +
		`"usage":{"input_tokens":11,"output_tokens":22,"cache_creation_input_tokens":33,"cache_read_input_tokens":44}}`
)

// meterStub answers POST /v1/events/batch like the metering service: it
// checks the ingest key, dedupes on event_id and answers one result per
// event. It keeps every byte it was sent.
type meterStub struct {
	mu       sync.Mutex
	received bytes.Buffer
	events   map[string]client.Event
	ids      []string // event_id of every event sent, in order
	failNext bool     // answer the next batch with 503 after reading it
}

func (m *meterStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	m.mu.Lock()
	defer m.mu.Unlock()
	_ = r.Header.Write(&m.received)
	m.received.Write(body)
	if r.Method != http.MethodPost || r.URL.Path != "/v1/events/batch" {
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+ingestKey {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var batch struct {
		Events []client.Event `json:"events"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&batch); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	for _, ev := range batch.Events {
		m.ids = append(m.ids, ev.EventID)
	}
	if m.failNext {
		// The service saw the batch but the answer was lost; the client
		// cannot tell and sends it again.
		m.failNext = false
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	type result struct {
		Status string `json:"status"`
	}
	var out struct {
		Results []result `json:"results"`
	}
	for _, ev := range batch.Events {
		status := "created"
		if _, ok := m.events[ev.EventID]; ok {
			status = "duplicate"
		} else {
			m.events[ev.EventID] = ev
		}
		out.Results = append(out.Results, result{Status: status})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func newMeterStub() *meterStub { return &meterStub{events: map[string]client.Event{}} }

func fakeProvider(t *testing.T) *url.URL {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, response)
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func call(t *testing.T, proxyURL string) (int, string, time.Duration) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, proxyURL+"/v1/messages",
		strings.NewReader(`{"messages":[{"role":"user","content":"`+prompt+`"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Api-Key", apiKey)
	req.Header.Set(proxy.TenantHeader, "tenant-a")
	req.Header.Set(proxy.FeatureHeader, "chat")
	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("call through proxy: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), time.Since(start)
}

// A call through the proxy reaches the metering service as one event,
// through the real client library. What the service receives holds token
// counts and tags and nothing of the call: no prompt, no completion, no
// provider key.
func TestCallThroughProxyReachesTheService(t *testing.T) {
	stub := newMeterStub()
	meterSrv := httptest.NewServer(stub)
	defer meterSrv.Close()

	meter, err := client.New(meterSrv.URL, ingestKey)
	if err != nil {
		t.Fatal(err)
	}
	p, err := proxy.New(proxy.Config{Upstream: fakeProvider(t), Recorder: meter})
	if err != nil {
		t.Fatal(err)
	}
	proxySrv := httptest.NewServer(p)

	status, body, _ := call(t, proxySrv.URL)
	if status != http.StatusOK || body != response {
		t.Fatalf("got %d %q", status, body)
	}
	// Closing the server waits for the handler, which records the event.
	proxySrv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := meter.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	stub.mu.Lock()
	defer stub.mu.Unlock()
	got, ok := stub.events["msg_e2e"]
	if !ok {
		t.Fatalf("no event received; client stats %+v", meter.Stats())
	}
	if got.Timestamp.IsZero() {
		t.Fatal("event has no timestamp")
	}
	got.Timestamp, got.LatencyMs = time.Time{}, 0
	want := client.Event{
		EventID: "msg_e2e", TenantID: "tenant-a", Provider: "anthropic", Model: "claude-opus-5-5",
		Feature: "chat", InputTokens: 11, OutputTokens: 22, CacheReadTokens: 44, CacheWriteTokens: 33,
	}
	if got != want {
		t.Fatalf("received event = %+v, want %+v", got, want)
	}

	sent := stub.received.String()
	for _, secret := range []string{prompt, completion, apiKey} {
		if strings.Contains(sent, secret) {
			t.Fatalf("the metering service was sent %q", secret)
		}
	}
}

// With the metering service unreachable the call still succeeds, at once.
func TestFailsOpenWhenMeteringIsDown(t *testing.T) {
	// A metering service that is down: it drops every connection unanswered.
	// The listener stays open for the whole test, so its port cannot be
	// handed to the next server started here, as a closed port could.
	down, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = down.Close() })
	go func() {
		for {
			conn, err := down.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	meterURL := "http://" + down.Addr().String()

	meter, err := client.New(meterURL, ingestKey, client.WithFlushInterval(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	p, err := proxy.New(proxy.Config{Upstream: fakeProvider(t), Recorder: meter})
	if err != nil {
		t.Fatal(err)
	}
	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	for range 3 {
		status, body, took := call(t, proxySrv.URL)
		if status != http.StatusOK || body != response {
			t.Fatalf("got %d %q", status, body)
		}
		if took > 2*time.Second {
			t.Fatalf("the call took %v with metering down", took)
		}
	}

	// The proxy hands each event to the client just after the caller has its
	// answer, so wait for all three: closing earlier can find an empty queue
	// and succeed.
	deadline := time.Now().Add(5 * time.Second)
	for p.Stats().Recorded < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("proxy stats = %+v, want 3 recorded", p.Stats())
		}
		time.Sleep(time.Millisecond)
	}

	// The events are lost, and counted as lost, once Close gives up.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := meter.Close(ctx); err == nil {
		t.Fatal("Close reported success with the service down")
	}
	if got := meter.Stats(); got.Sent != 0 || got.Dropped != 3 {
		t.Fatalf("client stats = %+v, want 3 dropped", got)
	}
}

// A generated chat completion id is made once per response: when the first
// send fails, the retry carries the same id, so it dedupes instead of
// adding a second event.
func TestGeneratedChatIDSurvivesRetry(t *testing.T) {
	stub := newMeterStub()
	stub.failNext = true
	meterSrv := httptest.NewServer(stub)
	defer meterSrv.Close()

	meter, err := client.New(meterSrv.URL, ingestKey,
		client.WithFlushInterval(10*time.Millisecond), client.WithBackoff(time.Millisecond, 5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"chatcmpl-1","object":"chat.completion","model":"m",`+
			`"usage":{"prompt_tokens":7,"completion_tokens":3}}`)
	}))
	defer upstream.Close()
	upURL, _ := url.Parse(upstream.URL)
	p, err := proxy.New(proxy.Config{Upstream: upURL, Recorder: meter,
		ChatProvider: "self-hosted", GenerateChatEventIDs: true})
	if err != nil {
		t.Fatal(err)
	}
	proxySrv := httptest.NewServer(p)
	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set(proxy.TenantHeader, "tenant-a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	proxySrv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := meter.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	stub.mu.Lock()
	defer stub.mu.Unlock()
	if len(stub.ids) != 2 || stub.ids[0] != stub.ids[1] {
		t.Fatalf("sent event ids %q, want the same id twice", stub.ids)
	}
	if !strings.HasPrefix(stub.ids[0], "proxy-") {
		t.Fatalf("event id %q is not a generated id", stub.ids[0])
	}
	if _, ok := stub.events[stub.ids[0]]; !ok || len(stub.events) != 1 {
		t.Fatalf("received %v, want one event with id %q", stub.events, stub.ids[0])
	}
}
