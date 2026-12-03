// Command lumecount-proxy is the capture proxy a customer runs next to their
// app. See docs/proxy.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/CheeseBurger7/lumecount-proxy/client"
	"github.com/CheeseBurger7/lumecount-proxy/provider"
	"github.com/CheeseBurger7/lumecount-proxy/proxy"
)

const (
	defaultUpstream = "https://api.anthropic.com"
	// Loopback by default: the proxy has no authentication of its own, so
	// reaching it from other hosts is something the operator opts into.
	defaultListenAddr = "127.0.0.1:8081"

	// defaultShutdownGrace is how long in-flight calls get after SIGTERM.
	// With the 10 s for sending queued events and the abort wait it fits in
	// the default Kubernetes terminationGracePeriodSeconds of 30.
	defaultShutdownGrace = 15 * time.Second
	// meterCloseTimeout is how long queued events get to reach the
	// metering service once every call has returned.
	meterCloseTimeout = 10 * time.Second
	// abortWait is how long calls still running at the end of the grace
	// period get to return after they are cancelled. Cancelling closes the
	// upstream connection, so a handler returns within milliseconds; this
	// only bounds a stuck one.
	abortWait = 2 * time.Second
)

// version is the release this binary was built from. Release builds set
// it with -ldflags "-X main.version=v1.2.3" (see scripts/build-proxy.sh);
// a plain go build or go run reports "dev".
var version = "dev"

func main() {
	if wantsVersion(os.Args[1:]) {
		fmt.Println("lumecount-proxy", version)
		return
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("proxy failed", "err", err)
		os.Exit(1)
	}
}

type config struct {
	listenAddr    string
	upstream      *url.URL
	meterEndpoint string
	meterKey      string
	// chatProvider labels events from OpenAI-compatible chat completions.
	// Empty: those calls are forwarded but not metered.
	chatProvider string
	// generateChatIDs is set when the upstream is not a known provider host:
	// chat completion events then get an id made by the proxy.
	generateChatIDs bool
	// defaultTenant is the tenant of calls without X-Meter-Tenant. Empty:
	// those calls are forwarded but not metered.
	defaultTenant string
	// billedRefusals replaces the built-in list of refusal categories the
	// provider bills before any output. Nil: the built-in list.
	billedRefusals []string
	// shutdownGrace is how long in-flight calls get to finish after
	// SIGTERM before they are cut off.
	shutdownGrace time.Duration
}

// maxTenantLen matches the tenant_id limit in ingest; a longer default
// tenant would get every untagged event refused.
const maxTenantLen = 256

// knownChatProviders gives the provider label for chat completions when the
// upstream is a provider's own API host. Any other host, such as a gateway
// or a self-hosted server, needs CHAT_COMPLETIONS_PROVIDER: a guessed label
// would put the usage on the wrong price book entry.
var knownChatProviders = map[string]string{
	"api.openai.com":    "openai",
	"api.anthropic.com": "anthropic", // the provider's OpenAI SDK compatibility layer
}

// loadConfig reads the configuration from the environment. Error messages
// name the variable and never include its value. lookupEnv has the
// signature of os.LookupEnv, because PROXY_DEFAULT_TENANT set to empty
// means something different from PROXY_DEFAULT_TENANT unset.
func loadConfig(lookupEnv func(string) (string, bool)) (config, error) {
	getenv := func(k string) string { v, _ := lookupEnv(k); return v }
	cfg := config{
		listenAddr:    getenv("LISTEN_ADDR"),
		meterEndpoint: getenv("METER_ENDPOINT"),
		meterKey:      getenv("METER_INGEST_KEY"),
	}
	if cfg.listenAddr == "" {
		cfg.listenAddr = defaultListenAddr
	}
	if cfg.meterEndpoint == "" {
		return config{}, errors.New("METER_ENDPOINT is required")
	}
	if cfg.meterKey == "" {
		return config{}, errors.New("METER_INGEST_KEY is required")
	}
	raw := getenv("UPSTREAM_URL")
	if raw == "" {
		raw = defaultUpstream
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return config{}, errors.New("UPSTREAM_URL must be an http or https URL with a host")
	}
	cfg.upstream = u
	// The label must pass the ingest rule, or ingest would refuse every
	// chat completion event the proxy sends. Checked at startup so a bad value
	// stops the proxy instead of losing usage silently.
	cfg.chatProvider = provider.Normalize(getenv("CHAT_COMPLETIONS_PROVIDER"))
	if cfg.chatProvider != "" {
		if reason := provider.Check(cfg.chatProvider); reason != "" {
			return config{}, fmt.Errorf("CHAT_COMPLETIONS_PROVIDER %s", reason)
		}
	} else {
		cfg.chatProvider = knownChatProviders[strings.ToLower(u.Hostname())]
	}
	// Only a provider's own API host has response ids the proxy can vouch
	// for, whatever label CHAT_COMPLETIONS_PROVIDER gives.
	_, known := knownChatProviders[strings.ToLower(u.Hostname())]
	cfg.generateChatIDs = !known
	// Unset: meter untagged calls under the reserved tenant. Set to
	// empty: forward them without metering, as before.
	tenant, ok := lookupEnv("PROXY_DEFAULT_TENANT")
	if !ok {
		tenant = proxy.UnassignedTenant
	}
	if len(tenant) > maxTenantLen {
		return config{}, fmt.Errorf("PROXY_DEFAULT_TENANT must be at most %d bytes", maxTenantLen)
	}
	cfg.defaultTenant = tenant
	// Unset: the built-in list. Set: a comma-separated list that
	// replaces it; set to empty bills no refusal without output.
	if raw, ok := lookupEnv("PROXY_BILLED_REFUSAL_CATEGORIES"); ok {
		cfg.billedRefusals = parseList(raw)
		for _, c := range cfg.billedRefusals {
			if !proxy.ValidRefusalCategory(c) {
				return config{}, errors.New("PROXY_BILLED_REFUSAL_CATEGORIES entries must be lowercase letters, digits or underscores, at most 64 each")
			}
		}
	}
	cfg.shutdownGrace = defaultShutdownGrace
	if raw := getenv("PROXY_SHUTDOWN_GRACE"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return config{}, errors.New("PROXY_SHUTDOWN_GRACE must be a positive duration such as 15s or 10m")
		}
		cfg.shutdownGrace = d
	}
	return cfg, nil
}

// warnUnmeteredChat logs one warning at startup when chat completions will
// be forwarded but not metered: the upstream host is not a known provider
// host and CHAT_COMPLETIONS_PROVIDER is empty, so there is no label to put
// on their events. Without it the gap shows only in
// the skip counter and per-call log lines. The proxy still starts, because
// it may be used only for Messages through a gateway.
func warnUnmeteredChat(log *slog.Logger, cfg config) {
	if cfg.chatProvider != "" {
		return
	}
	log.Warn("proxy: chat completions will be forwarded but not metered; set CHAT_COMPLETIONS_PROVIDER to the provider label for this upstream",
		"upstream", cfg.upstream.Host)
}

// wantsVersion reports whether the only argument asks for the version. The
// proxy is configured from the environment and takes no other arguments.
func wantsVersion(args []string) bool {
	if len(args) != 1 {
		return false
	}
	switch args[0] {
	case "-version", "--version", "version":
		return true
	}
	return false
}

// parseList splits a comma-separated value, trimming spaces and dropping
// empty entries. The result is never nil, so an empty value can be told
// apart from an unset one.
func parseList(raw string) []string {
	out := []string{}
	for _, v := range strings.Split(raw, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func run(log *slog.Logger) error {
	cfg, err := loadConfig(os.LookupEnv)
	if err != nil {
		return err
	}
	warnUnmeteredChat(log, cfg)
	meter, err := client.New(cfg.meterEndpoint, cfg.meterKey, client.WithLogger(log))
	if err != nil {
		return fmt.Errorf("METER_ENDPOINT or METER_INGEST_KEY: %w", err)
	}
	handler, err := proxy.New(proxy.Config{
		Upstream: cfg.upstream, Recorder: meter, Log: log, ChatProvider: cfg.chatProvider,
		GenerateChatEventIDs: cfg.generateChatIDs,
		DefaultTenant:        cfg.defaultTenant, BilledRefusalCategories: cfg.billedRefusals,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", cfg.listenAddr)
	if err != nil {
		return err
	}
	log.Info("listening", "version", version, "addr", cfg.listenAddr, "upstream", cfg.upstream.Host,
		"chat_completions_provider", cfg.chatProvider,
		"chat_event_ids", chatIDSource(cfg.generateChatIDs),
		"default_tenant", cfg.defaultTenant,
		"billed_refusal_categories", billedList(cfg.billedRefusals),
		"shutdown_grace", cfg.shutdownGrace.String())
	err = serveUntilDone(ctx, ln, handler, cfg.shutdownGrace, log)

	// Every handler has returned, so every event a call produced is queued;
	// now send them.
	closeCtx, cancel := context.WithTimeout(context.Background(), meterCloseTimeout)
	defer cancel()
	if cerr := meter.Close(closeCtx); cerr != nil {
		log.Warn("some usage events were not delivered", "err", cerr.Error())
	}
	log.Info("stopped", stoppedCounters(handler.Stats(), meter.Stats())...)
	return err
}

// serveUntilDone serves h on ln until ctx is cancelled (SIGTERM), then
// stops accepting calls and gives the in-flight ones up to grace to finish.
// Calls still running at the deadline are cancelled, which closes their
// upstream connection: a stream cut off this way is recorded as partial,
// as when the caller hangs up. It returns only once
// every handler has returned, or abortWait after the cancel, so the caller
// can close the metering client knowing the events are queued.
func serveUntilDone(ctx context.Context, ln net.Listener, h http.Handler, grace time.Duration, log *slog.Logger) error {
	callsCtx, cutOff := context.WithCancel(context.Background())
	defer cutOff()
	var (
		wg       sync.WaitGroup
		inFlight atomic.Int64
		mu       sync.Mutex
		draining bool // set before waiting, so wg.Add never races wg.Wait
	)
	enter := func() bool {
		mu.Lock()
		defer mu.Unlock()
		if draining {
			return false
		}
		wg.Add(1)
		return true
	}
	drain := func() {
		mu.Lock()
		draining = true
		mu.Unlock()
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !enter() {
				// A request on a kept-alive connection after the grace
				// period ended: the caller retries elsewhere.
				w.Header().Set("Connection", "close")
				http.Error(w, "llm-usage-meter proxy: shutting down", http.StatusServiceUnavailable)
				return
			}
			inFlight.Add(1)
			// Deferred: ReverseProxy aborts a cut-off response with a panic,
			// which the server recovers.
			defer func() { inFlight.Add(-1); wg.Done() }()
			h.ServeHTTP(w, r)
		}),
		// No read or write timeout: an LLM call can take minutes.
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return callsCtx },
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down", "grace", grace.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), grace)
	err := srv.Shutdown(shutdownCtx)
	cancel()
	drain()
	if err == nil {
		wg.Wait() // already returned; Shutdown waits for idle connections
		return nil
	}
	log.Warn("shutdown: grace period ended, cutting off in-flight calls",
		"grace", grace.String(), "calls", inFlight.Load())
	cutOff()
	returned := make(chan struct{})
	go func() { wg.Wait(); close(returned) }()
	select {
	case <-returned:
	case <-time.After(abortWait):
		log.Warn("shutdown: some calls did not return after being cut off; their events may be lost",
			"calls", inFlight.Load())
	}
	return fmt.Errorf("shutdown: in-flight calls did not finish within %s: %w", grace, err)
}

// stoppedCounters are the attributes of the shutdown log line.
// calls_conflict counts events ingest refused as a conflict: two calls
// shared an event id. The client logs their ids when it happens.
func stoppedCounters(ps proxy.Stats, ms client.Stats) []any {
	return []any{
		"calls_recorded", ps.Recorded, "calls_skipped", ps.Skipped,
		"calls_untagged", ps.Untagged, "calls_partial", ps.Partial,
		"calls_conflict", ms.Conflicts,
		"refusals_unbilled", ps.RefusalsUnbilled, "refusals_unknown_category", ps.RefusalsUnknownCategory,
		"fallback_usage_mismatches", ps.FallbackUsageMismatches,
		"events_sent", ms.Sent, "events_rejected", ms.Rejected, "events_dropped", ms.Dropped,
	}
}

// billedList is the billed refusal list in effect, for the startup log.
func billedList(configured []string) string {
	if configured == nil {
		configured = proxy.DefaultBilledRefusalCategories
	}
	return strings.Join(configured, ",")
}

// chatIDSource names where chat completion event ids come from, for the
// startup log.
func chatIDSource(generated bool) string {
	if generated {
		return "generated"
	}
	return "response"
}
