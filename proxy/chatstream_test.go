package proxy

import (
	"bufio"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/CheeseBurger7/lumecount-proxy/client"
)

// Chunks have the shape of ChatCompletionChunk from OpenAI's API spec, as
// sent with stream_options.include_usage: every chunk carries "usage":
// null except the extra one before [DONE], whose choices are empty.
const (
	chatChunkFirst = `data: {"id":"chatcmpl-stream1","object":"chat.completion.chunk","created":1741570283,` +
		`"model":"gpt-5.1-2025-11-13","system_fingerprint":"fp_1","choices":[{"index":0,` +
		`"delta":{"role":"assistant","content":""},"logprobs":null,"finish_reason":null}],"usage":null,"obfuscation":"q9"}` + "\n\n"
	chatChunkContent = `data: {"id":"chatcmpl-stream1","object":"chat.completion.chunk","created":1741570283,` +
		`"model":"gpt-5.1-2025-11-13","choices":[{"index":0,"delta":{"content":"` + secretCompletion + `"},` +
		`"logprobs":null,"finish_reason":null}],"usage":null}` + "\n\n" +
		`data: {"id":"chatcmpl-stream1","object":"chat.completion.chunk","created":1741570283,` +
		`"model":"gpt-5.1-2025-11-13","choices":[{"index":0,"delta":{},"logprobs":null,"finish_reason":"stop"}],"usage":null}` + "\n\n"
	chatChunkUsage = `data: {"id":"chatcmpl-stream1","object":"chat.completion.chunk","created":1741570283,` +
		`"model":"gpt-5.1-2025-11-13","choices":[],"usage":{"prompt_tokens":1117,"completion_tokens":46,` +
		`"total_tokens":1163,"prompt_tokens_details":{"cached_tokens":1024,"audio_tokens":0},` +
		`"completion_tokens_details":{"reasoning_tokens":12}}}` + "\n\n"
	chatChunkDone = "data: [DONE]\n\n"

	chatStreamBody = chatChunkFirst + chatChunkContent + chatChunkUsage + chatChunkDone
)

var chatStreamWant = client.Event{
	EventID: "chatcmpl-stream1", Provider: "openai", Model: "gpt-5.1-2025-11-13",
	InputTokens: 93, OutputTokens: 46, CacheReadTokens: 1024,
}

// meterChatStream feeds body to a chatStreamMeter in pieces of the given
// size.
func meterChatStream(body string, piece int) (metered, string) {
	s := chatStreamMeter{provider: "openai"}
	for len(body) > 0 {
		n := min(piece, len(body))
		s.write([]byte(body[:n]))
		body = body[n:]
	}
	return s.result()
}

func TestChatStreamUsage(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "whole", body: chatStreamBody},
		{name: "CRLF line ends", body: strings.ReplaceAll(chatStreamBody, "\n", "\r\n")},
		{name: "no space after data:", body: strings.ReplaceAll(chatStreamBody, "data: ", "data:")},
		{name: "comments and keep-alives", body: ": keep-alive\n\n" + chatChunkFirst + ": ping\n\n" +
			chatChunkContent + chatChunkUsage + chatChunkDone},
		{name: "usage split over two data lines", body: chatChunkFirst + chatChunkContent +
			strings.Replace(chatChunkUsage, `"choices":[],`, "\n"+`data: "choices":[],`, 1) + chatChunkDone},
		{name: "no cache details", body: chatChunkFirst + strings.Replace(chatChunkUsage,
			`"prompt_tokens_details":{"cached_tokens":1024,"audio_tokens":0},`, `"prompt_tokens_details":null,`, 1) + chatChunkDone},
	}
	for _, tt := range tests {
		for _, piece := range []int{1, 7, 64, len(tt.body)} {
			got, reason := meterChatStream(tt.body, piece)
			want := chatStreamWant
			if tt.name == "no cache details" {
				want.InputTokens, want.CacheReadTokens = 1117, 0
			}
			if reason != "" || got.serving != want || got.partial {
				t.Fatalf("%s, pieces of %d: event = %+v partial %v, reason %q; want %+v",
					tt.name, piece, got.serving, got.partial, reason, want)
			}
		}
	}
}

func TestChatStreamNotMetered(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "caller did not ask for usage", body: strings.ReplaceAll(chatChunkFirst+chatChunkContent, `,"usage":null`, "") + chatChunkDone,
			want: "include_usage"},
		{name: "usage null on every chunk", body: chatChunkFirst + chatChunkContent + chatChunkDone, want: "include_usage"},
		{name: "cut off before the usage chunk", body: chatChunkFirst + chatChunkContent, want: "before its usage chunk"},
		{name: "empty", body: "", want: "before its usage chunk"},
		{name: "error chunk", body: chatChunkFirst + `data: {"error":{"message":"overloaded","type":"server_error"}}` + "\n\n" +
			chatChunkUsage + chatChunkDone, want: "error in the stream"},
		{name: "usage chunk is not JSON", body: chatChunkFirst + `data: {"usage":{"prompt_tokens":` + "\n\n" + chatChunkDone,
			want: "could not be read"},
		{name: "more cached than prompt tokens", body: strings.Replace(chatChunkUsage, `"cached_tokens":1024`, `"cached_tokens":2000`, 1) +
			chatChunkDone, want: "inconsistent token counts"},
		{name: "no completion_tokens", body: strings.Replace(chatChunkUsage, `"completion_tokens":46,`, "", 1) + chatChunkDone,
			want: "no completion id, model or token counts"},
		{name: "not a chunk", body: strings.Replace(chatChunkUsage, "chat.completion.chunk", "chat.completion", 1) + chatChunkDone,
			want: "no completion id, model or token counts"},
		{name: "no model", body: strings.Replace(chatChunkUsage, `"model":"gpt-5.1-2025-11-13",`, "", 1) + chatChunkDone,
			want: "no completion id, model or token counts"},
	}
	for _, tt := range tests {
		got, reason := meterChatStream(tt.body, 5)
		if !strings.Contains(reason, tt.want) {
			t.Errorf("%s: reason = %q, want it to contain %q (event %+v)", tt.name, reason, tt.want, got.serving)
		}
	}
}

// Text that spells a usage key is escaped inside its JSON string, so it is
// never mistaken for a usage chunk.
func TestChatStreamContentCannotFakeUsage(t *testing.T) {
	fake := `data: {"id":"chatcmpl-stream1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,` +
		`"delta":{"content":"\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}"}}],"usage":null}` + "\n\n"
	if _, reason := meterChatStream(chatChunkFirst+fake+chatChunkDone, 3); !strings.Contains(reason, "include_usage") {
		t.Fatalf("reason = %q, want the stream skipped for want of a usage chunk", reason)
	}
}

// A stream that ends after its usage chunk but before [DONE] is recorded as
// partial.
func TestChatStreamWithoutDoneIsPartial(t *testing.T) {
	got, reason := meterChatStream(chatChunkFirst+chatChunkContent+chatChunkUsage, 9)
	want := chatStreamWant
	want.Partial = true
	if reason != "" || !got.partial || got.serving != want {
		t.Fatalf("event = %+v partial %v, reason %q; want %+v", got.serving, got.partial, reason, want)
	}
}

func TestChatStreamMeterMemoryIsBounded(t *testing.T) {
	s := chatStreamMeter{provider: "openai"}
	s.write([]byte(chatChunkFirst))
	small := []byte(`data: {"choices":[{"delta":{"content":"` + strings.Repeat("y", 512) + `"}}],"usage":null}` + "\n\n")
	big := []byte(`data: {"choices":[{"delta":{"content":"` + strings.Repeat("z", 256<<10) + `"}}],"usage":null}` + "\n\n")
	for range 4000 { // about 2 MiB of ordinary chunks
		s.write(small)
	}
	for range 16 { // and 4 MiB in chunks over the limit
		s.write(big)
	}
	if c := cap(s.line) + cap(s.data); c > 2*maxChatChunkBytes+4096 {
		t.Fatalf("meter holds %d bytes after 6 MiB of content", c)
	}
	s.write([]byte(chatChunkUsage + chatChunkDone))
	if got, reason := s.result(); reason != "" || got.serving != chatStreamWant {
		t.Fatalf("event = %+v, reason = %q", got.serving, reason)
	}
}

func TestChatStreamIsForwardedUnchangedAndMetered(t *testing.T) {
	f := newFixture(t, streamed(nil, chatChunkFirst, chatChunkContent, chatChunkUsage, chatChunkDone), withChatProvider("openai"))
	resp, body := f.post(t, "/v1/chat/completions", tags)
	if resp.StatusCode != http.StatusOK || body != chatStreamBody {
		t.Fatalf("status %d, stream changed: %q", resp.StatusCode, body)
	}
	f.waitStats(t, Stats{Recorded: 1})
	got := f.rec.all()[0]
	if got.Timestamp.IsZero() || got.LatencyMs < 0 {
		t.Fatalf("timestamp %v or latency %d out of range", got.Timestamp, got.LatencyMs)
	}
	got.Timestamp, got.LatencyMs = time.Time{}, 0
	want := chatStreamWant
	want.TenantID, want.Feature = "tenant-a", "chat"
	if got != want {
		t.Fatalf("event = %+v, want %+v", got, want)
	}
	if logs := f.logs.String(); strings.Contains(logs, secretCompletion) || strings.Contains(logs, "tenant-a") {
		t.Fatalf("log contains part of the call:\n%s", logs)
	}
}

// The server holds the rest of the stream back until the caller has read
// the first chunk through the proxy, so a proxy that buffered would hang.
func TestChatStreamFirstByteIsNotDelayed(t *testing.T) {
	gate := make(chan struct{})
	f := newFixture(t, streamed(gate, chatChunkFirst, chatChunkContent, chatChunkUsage+chatChunkDone), withChatProvider("openai"))

	req, err := http.NewRequest(http.MethodPost, f.proxy.URL+"/v1/chat/completions", strings.NewReader(requestBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(TenantHeader, "tenant-a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	watchdog := time.AfterFunc(10*time.Second, func() { _ = resp.Body.Close() })
	defer watchdog.Stop()

	r := bufio.NewReader(resp.Body)
	read := func(want string) {
		t.Helper()
		got := make([]byte, len(want))
		if _, err := io.ReadFull(r, got); err != nil || string(got) != want {
			t.Fatalf("read %q, err %v; want %q while the server is still holding the rest", got, err, want)
		}
	}
	read(chatChunkFirst)
	if got := f.p.Stats(); got != (Stats{}) {
		t.Fatalf("stats = %+v before the stream ended", got)
	}
	gate <- struct{}{}
	read(chatChunkContent)
	gate <- struct{}{}
	read(chatChunkUsage + chatChunkDone)

	f.waitStats(t, Stats{Recorded: 1})
	if ev := f.rec.all()[0]; ev.EventID != "chatcmpl-stream1" || ev.OutputTokens != 46 {
		t.Fatalf("event = %+v", ev)
	}
}

// A dropped connection after the usage chunk gives a partial event.
func TestChatStreamDroppedAfterUsageIsPartial(t *testing.T) {
	f := newFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, chatChunkFirst+chatChunkContent+chatChunkUsage)
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler) // drop the connection without [DONE]
	}, withChatProvider("openai"))
	req, err := http.NewRequest(http.MethodPost, f.proxy.URL+"/v1/chat/completions", strings.NewReader(requestBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(TenantHeader, "tenant-a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	f.waitStats(t, Stats{Recorded: 1, Partial: 1})
	if got := f.rec.all()[0]; !got.Partial || got.OutputTokens != 46 {
		t.Fatalf("event = %+v, want partial with the usage chunk counts", got)
	}
}

// Generated ids apply to streamed chat completions as well.
func TestChatStreamGeneratedID(t *testing.T) {
	f := newFixture(t, streamed(nil, chatStreamBody), withChatProvider("self-hosted"), withGeneratedChatIDs)
	f.post(t, "/v1/chat/completions", tags)
	f.waitStats(t, Stats{Recorded: 1})
	got := f.rec.all()[0]
	if !regexp.MustCompile(`^proxy-[0-9a-f]{32}$`).MatchString(got.EventID) || got.UpstreamID != "chatcmpl-stream1" {
		t.Fatalf("event id %q, upstream id %q; want a generated id and the response id", got.EventID, got.UpstreamID)
	}
}

func TestChatStreamForwardedButNotMetered(t *testing.T) {
	noUsage := chatChunkFirst + chatChunkContent + chatChunkDone
	tests := []struct {
		name     string
		provider string
		respond  http.HandlerFunc
		body     string
	}{
		{name: "no usage chunk", provider: "openai", respond: streamed(nil, noUsage), body: noUsage},
		{name: "no provider label", provider: "", respond: streamed(nil, chatStreamBody), body: chatStreamBody},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, tt.respond, withChatProvider(tt.provider))
			resp, body := f.post(t, "/v1/chat/completions", tags)
			if resp.StatusCode != http.StatusOK || body != tt.body {
				t.Fatalf("got %d %q", resp.StatusCode, body)
			}
			f.waitStats(t, Stats{Skipped: 1})
			if n := len(f.rec.all()); n != 0 {
				t.Fatalf("recorded %d events, want 0", n)
			}
			if tt.name == "no usage chunk" && !strings.Contains(f.logs.String(), "include_usage") {
				t.Fatalf("skip reason does not name include_usage:\n%s", f.logs.String())
			}
		})
	}
}
