package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/CheeseBurger7/lumecount-proxy/client"
	"github.com/CheeseBurger7/lumecount-proxy/proxy"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := loadConfig(env(map[string]string{
		"METER_ENDPOINT":   "https://meter.example.com",
		"METER_INGEST_KEY": "lum_ingest_abc",
	}))
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.listenAddr != "127.0.0.1:8081" || cfg.upstream.String() != "https://api.anthropic.com" {
		t.Fatalf("defaults = %q, %q", cfg.listenAddr, cfg.upstream)
	}
	if cfg.meterEndpoint != "https://meter.example.com" || cfg.meterKey != "lum_ingest_abc" {
		t.Fatalf("meter settings = %q, %q", cfg.meterEndpoint, cfg.meterKey)
	}
	if cfg.chatProvider != "anthropic" {
		t.Fatalf("chat provider for the default upstream = %q", cfg.chatProvider)
	}
	if cfg.defaultTenant != "_unassigned" {
		t.Fatalf("default tenant = %q, want _unassigned", cfg.defaultTenant)
	}
}

func TestLoadConfigDefaultTenant(t *testing.T) {
	tests := map[string]struct {
		set   bool
		value string
		want  string
	}{
		"unset":  {want: "_unassigned"},
		"empty":  {set: true, value: "", want: ""}, // forward untagged calls without metering
		"custom": {set: true, value: "untagged-calls", want: "untagged-calls"},
	}
	for name, tt := range tests {
		m := map[string]string{"METER_ENDPOINT": "https://meter.example.com", "METER_INGEST_KEY": "lum_ingest_abc"}
		if tt.set {
			m["PROXY_DEFAULT_TENANT"] = tt.value
		}
		cfg, err := loadConfig(env(m))
		if err != nil {
			t.Fatalf("%s: loadConfig: %v", name, err)
		}
		if cfg.defaultTenant != tt.want {
			t.Errorf("%s: default tenant = %q, want %q", name, cfg.defaultTenant, tt.want)
		}
	}
}

func TestLoadConfigChatProvider(t *testing.T) {
	tests := []struct {
		upstream, setting, want string
		generateIDs             bool // unknown host: its ids are not vouched for
	}{
		{upstream: "https://api.openai.com", want: "openai"},
		{upstream: "https://API.OpenAI.com:443/", want: "openai"},
		{upstream: "https://api.anthropic.com", want: "anthropic"},
		{upstream: "http://gateway.internal:9000", want: "", generateIDs: true}, // unknown host: not guessed
		{upstream: "http://vllm.internal:8000", setting: "Self-Hosted", want: "self-hosted", generateIDs: true},
		{upstream: "https://api.openai.com", setting: "azure-openai", want: "azure-openai"},
	}
	for _, tt := range tests {
		cfg, err := loadConfig(env(map[string]string{
			"METER_ENDPOINT":            "https://meter.example.com",
			"METER_INGEST_KEY":          "lum_ingest_abc",
			"UPSTREAM_URL":              tt.upstream,
			"CHAT_COMPLETIONS_PROVIDER": tt.setting,
		}))
		if err != nil {
			t.Fatalf("%s: loadConfig: %v", tt.upstream, err)
		}
		if cfg.chatProvider != tt.want {
			t.Errorf("%s with %q: chat provider = %q, want %q", tt.upstream, tt.setting, cfg.chatProvider, tt.want)
		}
		if cfg.generateChatIDs != tt.generateIDs {
			t.Errorf("%s with %q: generate chat ids = %v, want %v", tt.upstream, tt.setting, cfg.generateChatIDs, tt.generateIDs)
		}
	}
}

func TestWarnUnmeteredChat(t *testing.T) {
	tests := []struct {
		name, upstream, setting string
		want                    bool
	}{
		{name: "known openai host", upstream: "https://api.openai.com"},
		{name: "known anthropic host", upstream: "https://api.anthropic.com"},
		{name: "unknown host with setting", upstream: "http://vllm.internal:8000", setting: "self-hosted"},
		{name: "unknown host without setting", upstream: "http://gateway.internal:9000", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := loadConfig(env(map[string]string{
				"METER_ENDPOINT":            "https://meter.example.com",
				"METER_INGEST_KEY":          "lum_ingest_abc",
				"UPSTREAM_URL":              tt.upstream,
				"CHAT_COMPLETIONS_PROVIDER": tt.setting,
			}))
			if err != nil {
				t.Fatalf("loadConfig: %v", err)
			}
			var buf bytes.Buffer
			warnUnmeteredChat(slog.New(slog.NewJSONHandler(&buf, nil)), cfg)
			out := buf.String()
			if !tt.want {
				if out != "" {
					t.Fatalf("unexpected log: %s", out)
				}
				return
			}
			if strings.Count(out, "\n") != 1 || !strings.Contains(out, `"level":"WARN"`) ||
				!strings.Contains(out, "CHAT_COMPLETIONS_PROVIDER") || !strings.Contains(out, "not metered") {
				t.Fatalf("want one warning naming CHAT_COMPLETIONS_PROVIDER, got: %s", out)
			}
			if strings.Contains(out, "lum_ingest_abc") {
				t.Fatalf("warning leaks the ingest key: %s", out)
			}
		})
	}
}

func TestLoadConfigOverrides(t *testing.T) {
	cfg, err := loadConfig(env(map[string]string{
		"METER_ENDPOINT":   "https://meter.example.com",
		"METER_INGEST_KEY": "lum_ingest_abc",
		"UPSTREAM_URL":     "http://gateway.internal:9000/anthropic",
		"LISTEN_ADDR":      ":9001",
	}))
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.listenAddr != ":9001" || cfg.upstream.String() != "http://gateway.internal:9000/anthropic" {
		t.Fatalf("got %q, %q", cfg.listenAddr, cfg.upstream)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	const key = "lum_ingest_SECRET"
	tests := map[string]struct {
		env  map[string]string
		want string
	}{
		"no endpoint": {map[string]string{"METER_INGEST_KEY": key}, "METER_ENDPOINT"},
		"no key":      {map[string]string{"METER_ENDPOINT": "https://m.example.com"}, "METER_INGEST_KEY"},
		"bad upstream": {map[string]string{
			"METER_ENDPOINT": "https://m.example.com", "METER_INGEST_KEY": key, "UPSTREAM_URL": "api.anthropic.com",
		}, "UPSTREAM_URL"},
		"default tenant too long": {map[string]string{
			"METER_ENDPOINT": "https://m.example.com", "METER_INGEST_KEY": key,
			"PROXY_DEFAULT_TENANT": strings.Repeat("t", 257),
		}, "PROXY_DEFAULT_TENANT"},
	}
	for name, tt := range tests {
		_, err := loadConfig(env(tt.env))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want it to name %s", name, err, tt.want)
		}
		if err != nil && strings.Contains(err.Error(), key) {
			t.Errorf("%s: the error contains the key", name)
		}
	}
}

// CHAT_COMPLETIONS_PROVIDER must pass the ingest rule for provider labels, or
// ingest would refuse every chat completion event. A bad value stops the proxy
// at startup, and the error never repeats the value.
func TestLoadConfigRejectsBadChatProvider(t *testing.T) {
	for _, bad := range []string{"self hosted", " openai", "ópenai", "open/ai", strings.Repeat("p", 257)} {
		_, err := loadConfig(env(map[string]string{
			"METER_ENDPOINT":            "https://meter.example.com",
			"METER_INGEST_KEY":          "lum_ingest_abc",
			"UPSTREAM_URL":              "http://vllm.internal:8000",
			"CHAT_COMPLETIONS_PROVIDER": bad,
		}))
		if err == nil {
			t.Errorf("%q: loadConfig succeeded, want an error", bad)
			continue
		}
		if !strings.Contains(err.Error(), "CHAT_COMPLETIONS_PROVIDER") || strings.Contains(err.Error(), bad) {
			t.Errorf("%q: error %q should name the variable and not its value", bad, err)
		}
	}
}

func TestLoadConfigBilledRefusals(t *testing.T) {
	tests := map[string]struct {
		set   bool
		value string
		want  []string // nil: the built-in list
		err   bool
	}{
		"unset":          {want: nil},
		"empty":          {set: true, value: "", want: []string{}}, // bill no refusal without output
		"list":           {set: true, value: " bio, cyber ,,frontier_llm", want: []string{"bio", "cyber", "frontier_llm"}},
		"uppercase":      {set: true, value: "Bio", err: true},
		"space in entry": {set: true, value: "bio harm", err: true},
	}
	for name, tt := range tests {
		m := map[string]string{"METER_ENDPOINT": "https://meter.example.com", "METER_INGEST_KEY": "lum_ingest_abc"}
		if tt.set {
			m["PROXY_BILLED_REFUSAL_CATEGORIES"] = tt.value
		}
		cfg, err := loadConfig(env(m))
		if tt.err {
			if err == nil || !strings.Contains(err.Error(), "PROXY_BILLED_REFUSAL_CATEGORIES") || strings.Contains(err.Error(), tt.value) {
				t.Errorf("%s: err = %v, want one naming the variable and not the value", name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: loadConfig: %v", name, err)
		}
		if (cfg.billedRefusals == nil) != (tt.want == nil) || strings.Join(cfg.billedRefusals, ",") != strings.Join(tt.want, ",") {
			t.Errorf("%s: billed refusals = %#v, want %#v", name, cfg.billedRefusals, tt.want)
		}
	}
	if got := billedList(nil); got != "bio,frontier_llm,reasoning_extraction" {
		t.Errorf("built-in list = %q", got)
	}
}

// Conflicts are reported on their own, not folded into events_rejected, so id
// reuse shows up in the shutdown line.
func TestStoppedCountersReportConflictsSeparately(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	log.Info("stopped", stoppedCounters(
		proxy.Stats{Recorded: 7},
		client.Stats{Sent: 4, Rejected: 1, Conflicts: 2, Dropped: 3},
	)...)
	line := buf.String()
	for _, want := range []string{"calls_recorded=7", "calls_conflict=2", "events_sent=4", "events_rejected=1", "events_dropped=3"} {
		if !strings.Contains(line, want) {
			t.Errorf("shutdown line lacks %q: %s", want, line)
		}
	}
	if strings.Contains(line, "!BADKEY") {
		t.Errorf("odd number of attributes: %s", line)
	}
}

func TestWantsVersion(t *testing.T) {
	tests := map[string]struct {
		args []string
		want bool
	}{
		"no args":        {nil, false},
		"-version":       {[]string{"-version"}, true},
		"--version":      {[]string{"--version"}, true},
		"version":        {[]string{"version"}, true},
		"other flag":     {[]string{"-v"}, false},
		"extra argument": {[]string{"-version", "x"}, false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if got := wantsVersion(tc.args); got != tc.want {
				t.Fatalf("wantsVersion(%q) = %v, want %v", tc.args, got, tc.want)
			}
		})
	}
}
