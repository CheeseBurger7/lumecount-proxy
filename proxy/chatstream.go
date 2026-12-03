package proxy

import (
	"bytes"
	"encoding/json"

	"github.com/CheeseBurger7/lumecount-proxy/client"
)

// maxChatChunkBytes is the most data kept for one chunk of a streamed chat
// completion. The usage chunk has an empty choices array and is a few
// hundred bytes; a larger chunk carries content and is not read.
const maxChatChunkBytes = 64 << 10

// chatStreamDone is the data of the line that ends a chat completion stream.
var chatStreamDone = []byte("[DONE]")

// chatChunk is the part of a ChatCompletionChunk the proxy reads. Field
// names follow the type generated from OpenAI's API spec (see
// docs/proxy.md); choices, where the completion text travels, is never
// decoded.
type chatChunk struct {
	ID     string     `json:"id"`
	Object string     `json:"object"`
	Model  string     `json:"model"`
	Usage  *chatUsage `json:"usage"`
	// Error is set when the server reports a failure in the middle of the
	// stream; its content is not read.
	Error json.RawMessage `json:"error"`
}

// chatStreamMeter reads the usage out of a streamed chat completion as its
// bytes pass through.
//
// Usage arrives in one extra chunk before "data: [DONE]", and only when the
// caller set stream_options.include_usage; every other chunk has "usage":
// null. The proxy never adds that option, since it forwards requests
// unchanged, so a stream without it is skipped.
//
// Only chunks whose data holds a "usage" or "error" key are decoded. Text
// inside a JSON string has its quotes escaped, so those keys cannot come
// from the completion. Lines end with LF or CRLF.
type chatStreamMeter struct {
	provider string

	line     []byte
	lineOver bool
	data     []byte // data of the chunk being read, up to maxChatChunkBytes
	dataOver bool

	chunk   chatChunk // the last chunk that carried usage
	usage   bool      // a usage chunk was seen
	done    bool      // [DONE] seen: the stream is complete
	errored bool      // the server sent an error chunk
	unread  bool      // a usage or error chunk could not be read
}

// write consumes the next bytes of the stream. It reports true when they
// completed it.
func (s *chatStreamMeter) write(p []byte) bool {
	wasDone := s.done
	for len(p) > 0 && !s.done {
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			s.keep(p)
			break
		}
		s.keep(p[:i])
		s.endLine()
		p = p[i+1:]
	}
	return s.done && !wasDone
}

func (s *chatStreamMeter) keep(p []byte) {
	if room := maxChatChunkBytes - len(s.line); len(p) > room {
		p = p[:max(room, 0)]
		s.lineOver = true
	}
	s.line = append(s.line, p...)
}

func (s *chatStreamMeter) endLine() {
	line, over := bytes.TrimSuffix(s.line, []byte("\r")), s.lineOver
	s.line, s.lineOver = s.line[:0], false

	if len(line) == 0 && !over {
		s.dispatch()
		return
	}
	field, value, _ := bytes.Cut(line, []byte(":"))
	if string(field) != "data" {
		return // comments, event names and ids carry no usage
	}
	value = bytes.TrimPrefix(value, []byte(" "))
	if over || len(s.data)+len(value) > maxChatChunkBytes {
		s.dataOver = true
		return
	}
	if len(s.data) > 0 {
		s.data = append(s.data, '\n')
	}
	s.data = append(s.data, value...)
}

// dispatch handles the chunk that a blank line just ended.
func (s *chatStreamMeter) dispatch() {
	data, over := s.data, s.dataOver
	s.data, s.dataOver = s.data[:0], false

	switch {
	case over:
		return // a content chunk; see maxChatChunkBytes
	case bytes.Equal(bytes.TrimSpace(data), chatStreamDone):
		s.done = true
		return
	case !bytes.Contains(data, []byte(`"usage"`)) && !bytes.Contains(data, []byte(`"error"`)):
		return
	}
	var c chatChunk
	if err := json.Unmarshal(data, &c); err != nil {
		s.unread = true
		return
	}
	if len(c.Error) > 0 && string(c.Error) != "null" {
		s.errored = true
	}
	if c.Usage != nil {
		// Counts are totals for the request, so the latest chunk wins.
		s.chunk, s.usage = c, true
	}
}

// result returns the event for a finished stream, or why there is none.
//
// A stream with a usage chunk that ended before [DONE] is recorded as
// partial. The provider sends usage only in the chunk
// just before [DONE], so this is usually a stream cut at its last line; a
// server that repeats running totals on every chunk would undercount, which
// the partial flag shows. A stream that ended before any usage chunk has no
// counts and is skipped.
func (s *chatStreamMeter) result() (metered, string) {
	c := s.chunk
	switch {
	case s.unread:
		return metered{}, "a usage chunk in the stream could not be read"
	case s.errored:
		return metered{}, "the provider sent an error in the stream"
	case !s.usage && !s.done:
		return metered{}, "stream ended before its usage chunk was seen"
	case !s.usage:
		return metered{}, "stream has no usage chunk (the caller did not set stream_options.include_usage)"
	case c.Object != "chat.completion.chunk" || c.ID == "" || c.Model == "" ||
		c.Usage.PromptTokens == nil || c.Usage.CompletionTokens == nil:
		return metered{}, "usage chunk has no completion id, model or token counts"
	}
	ev, reason := chatUsageEvent(c.ID, c.Model, c.Usage, s.provider)
	if reason != "" {
		return metered{}, reason
	}
	if !s.done {
		ev.Partial = true
		return metered{serving: ev, partial: true}, ""
	}
	return metered{serving: ev}, ""
}

// eventsMeter reads usage events out of a response stream as it passes
// through. sseMeter reads Messages streams, chatStreamMeter chat
// completion streams.
type eventsMeter interface {
	// write consumes the next bytes and reports true when they completed
	// the stream.
	write(p []byte) bool
	// result returns the events of the stream so far, or why there are none.
	result() (metered, string)
}

// chatEventID gives a chat completion event a generated id when the
// upstream's ids cannot be vouched for, keeping the server's id beside it
// so the event can still be traced to the server's logs.
func (p *Proxy) chatEventID(ev *client.Event) {
	if p.newChatID == nil {
		return
	}
	ev.UpstreamID = ev.EventID
	ev.EventID = p.newChatID()
}
