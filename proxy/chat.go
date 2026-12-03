package proxy

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"

	"github.com/CheeseBurger7/lumecount-proxy/client"
)

// chatCompletion is the part of an OpenAI-compatible chat completion the
// proxy reads. Field names follow the ChatCompletion and CompletionUsage
// types generated from OpenAI's API spec (see docs/proxy.md); everything
// else, including the choices, is ignored by the decoder.
type chatCompletion struct {
	ID     string     `json:"id"`
	Object string     `json:"object"`
	Model  string     `json:"model"`
	Usage  *chatUsage `json:"usage"`
}

// chatUsage is the part of a CompletionUsage block the proxy reads. A
// streamed chat completion carries the same block in its last chunk.
type chatUsage struct {
	PromptTokens     *int64 `json:"prompt_tokens"`
	CompletionTokens *int64 `json:"completion_tokens"`
	// Optional, and null or absent on many OpenAI-compatible servers;
	// a missing count decodes to 0.
	PromptTokensDetails *struct {
		CachedTokens int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
}

// chatEvent maps a non-streamed chat completion to its usage event, or
// returns why it cannot be metered.
func chatEvent(body []byte, provider string) (client.Event, string) {
	var c chatCompletion
	if err := json.Unmarshal(body, &c); err != nil {
		return client.Event{}, "response is not a chat completion"
	}
	u := c.Usage
	if c.Object != "chat.completion" || c.ID == "" || c.Model == "" ||
		u == nil || u.PromptTokens == nil || u.CompletionTokens == nil {
		return client.Event{}, "response has no completion id, model or usage block"
	}
	return chatUsageEvent(c.ID, c.Model, u, provider)
}

// chatUsageEvent maps the counts of a chat completion, streamed or not, to
// a usage event. The caller has checked that id, model and both counts are
// present.
//
// prompt_tokens counts the whole prompt, and prompt_tokens_details.
// cached_tokens is the part of it read from the cache. The event schema
// keeps the two apart, so the cached tokens are
// subtracted from the input count. completion_tokens already includes
// reasoning tokens, which are billed as output, so it is copied as it is.
//
// prompt_tokens_details.cache_write_tokens is not read: the spec does not
// say whether it is part of prompt_tokens, and leaving it inside the input
// count can neither bill a token twice nor drop one.
func chatUsageEvent(id, model string, u *chatUsage, provider string) (client.Event, string) {
	var cached int64
	if u.PromptTokensDetails != nil {
		cached = u.PromptTokensDetails.CachedTokens
	}
	if *u.PromptTokens < 0 || *u.CompletionTokens < 0 || cached < 0 || cached > *u.PromptTokens {
		return client.Event{}, "response has inconsistent token counts"
	}
	return client.Event{
		// The provider's id is stable for the call, so a re-sent event dedupes.
		EventID:         id,
		Provider:        provider,
		Model:           model,
		InputTokens:     *u.PromptTokens - cached,
		OutputTokens:    *u.CompletionTokens,
		CacheReadTokens: cached,
	}, ""
}

// generatedEventIDPrefix marks an event id made by the proxy, so a reader
// of a statement can tell it from a provider's response id.
const generatedEventIDPrefix = "proxy-"

// generatedEventID returns a random event id for a chat completion from an
// upstream whose response ids the proxy cannot vouch for. 128 random bits make
// a collision within an org negligible. It is called once per response; the
// event, id included, is then re-sent as it is on every retry.
func generatedEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error
	return generatedEventIDPrefix + hex.EncodeToString(b[:])
}
