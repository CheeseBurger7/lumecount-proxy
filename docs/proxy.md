# Capture proxy

`lumecount-proxy` records usage from real LLM calls without the app writing event code. The customer
runs it next to their app and points the provider's base URL at it. It forwards every request and
response unchanged, reads the token counts from the response and sends one event per call through
the [Go client library](client.md). A call that the provider retried on a fallback model can give
more than one event, see [Fallback attempts](#fallback-attempts).

Today it meters **Anthropic Messages calls** (`POST /v1/messages`) and **OpenAI-compatible chat
completions** (`POST /v1/chat/completions`), streamed or not, see
[Chat completions](#chat-completions). A streamed chat completion is metered only when the caller
sets `stream_options.include_usage`, see [Streamed chat completions](#streamed-chat-completions).

## Run it

```sh
export METER_ENDPOINT='https://meter.example.com'   # the metering service
export METER_INGEST_KEY='lum_ingest_...'            # a key with the ingest scope
lumecount-proxy                                     # listens on 127.0.0.1:8081
```

Then send the provider call to the proxy with two extra headers. Everything else, including the
provider key, is what the app already sends:

```sh
curl http://127.0.0.1:8081/v1/messages \
  -H "x-api-key: $ANTHROPIC_API_KEY" -H 'anthropic-version: 2023-06-01' \
  -H 'content-type: application/json' \
  -H 'X-Meter-Tenant: tenant-a' -H 'X-Meter-Feature: chat' \
  -d '{"model": "claude-opus-5-5", "max_tokens": 256,
       "messages": [{"role": "user", "content": "Hello"}]}'
```

With an SDK, set its base URL to the proxy (for the Anthropic SDKs, `ANTHROPIC_BASE_URL`) and add
the two headers as default or per-request headers.

For streamed chat completions, also set `"stream_options": {"include_usage": true}` on every
request (`stream_options={"include_usage": True}` with the OpenAI Python SDK). The provider sends
token counts for a stream only when the request asks for them, and the proxy does not add the
option for you. A stream without it is forwarded but not metered, and is counted as skipped.

| Variable | Default | Purpose |
| --- | --- | --- |
| `METER_ENDPOINT` | required | Base URL of the metering service |
| `METER_INGEST_KEY` | required | API key with the `ingest` scope, created in the Lumecount dashboard |
| `UPSTREAM_URL` | `https://api.anthropic.com` | Provider base URL the proxy forwards to |
| `LISTEN_ADDR` | `127.0.0.1:8081` | Listen address |
| `CHAT_COMPLETIONS_PROVIDER` | from the upstream host, see below | `provider` label on events from chat completions |
| `PROXY_DEFAULT_TENANT` | `_unassigned` | `tenant_id` of calls without `X-Meter-Tenant`. Set it to empty to forward those calls without metering. See [Untagged calls](#untagged-calls) |
| `PROXY_BILLED_REFUSAL_CATEGORIES` | `bio,frontier_llm,reasoning_extraction` | Comma-separated refusal categories the provider bills before any output. Replaces the built-in list; set to empty to bill none. See [Refusals](#refusals) |
| `PROXY_SHUTDOWN_GRACE` | `15s` | How long in-flight calls get to finish after `SIGTERM`, as a Go duration (`90s`, `10m`). Calls still running then are cut off. See [Shutdown](#shutdown) |

| Header | Required | Meaning |
| --- | --- | --- |
| `X-Meter-Tenant` | no, but needed to bill the right tenant | `tenant_id` of the event |
| `X-Meter-Feature` | no | `feature` of the event |

Both headers are removed before the request goes to the provider. `GET /healthz` is answered by
the proxy itself.

## Build a release

Release binaries and the container image are published from tags of this repository once
released. To build them yourself from a checkout:

```sh
make dist VERSION=v0.1.0     # or: scripts/build.sh v0.1.0
```

This writes `dist/v0.1.0/` with one binary per platform,
`lumecount-proxy_<version>_<os>_<arch>` (`.exe` on Windows) for Linux, macOS and Windows on
`amd64` and `arm64`, and a `SHA256SUMS` file. Check a download against it with
`sha256sum -c SHA256SUMS --ignore-missing` (on macOS, `shasum -a 256 -c SHA256SUMS --ignore-missing`).
`lumecount-proxy -version` prints the version, and the startup log line includes it; a plain
`go build` or `go run` reports `dev`.

The build is reproducible: static (`CGO_ENABLED=0`), `-trimpath`, no VCS stamp and no build id, so
the same commit, version and Go toolchain give byte-identical binaries and anyone can rebuild a
release and compare checksums. The version must be a plain tag such as `v1.2.3` or
`v1.2.3-rc.1`.

The container image is built from the `Dockerfile` at the repository root:

```sh
docker build --build-arg VERSION=v0.1.0 -t lumecount-proxy:v0.1.0 .
docker run --rm -p 127.0.0.1:8081:8081 -e LISTEN_ADDR=0.0.0.0:8081   -e METER_ENDPOINT -e METER_INGEST_KEY lumecount-proxy:v0.1.0
```

It is a static binary on `distroless/static` (CA certificates, no shell, non-root user). The proxy
still listens on loopback by default. That suits a Kubernetes sidecar, which shares the app's
network namespace. With `docker run`, set `LISTEN_ADDR=0.0.0.0:8081` inside the container and
publish the port on `127.0.0.1` only, because the proxy has no authentication of its own.

## What is recorded

One event per call that the provider answered with `200` and a JSON message or a complete event
stream. For a JSON message:

| Event field | Source |
| --- | --- |
| `event_id` | response `id` (the provider's message id, so a re-sent event dedupes) |
| `tenant_id`, `feature` | `X-Meter-Tenant` (or `PROXY_DEFAULT_TENANT` when it is missing), `X-Meter-Feature` |
| `provider` | `anthropic` |
| `model` | response `model` (the model that served the call, not the requested alias) |
| `input_tokens` | `usage.input_tokens` |
| `output_tokens` | `usage.output_tokens` |
| `cache_read_tokens` | `usage.cache_read_input_tokens` (`null` counts as 0) |
| `cache_write_tokens` | `usage.cache_creation_input_tokens` (`null` counts as 0) |
| `latency_ms` | from the request reaching the proxy to the last response byte read |
| `timestamp` | when the request reached the proxy |

The field names were checked against the provider's
[Create a Message](https://platform.claude.com/docs/en/api/messages/create) reference on
2026-11-14. It states that total input is the sum of `input_tokens`,
`cache_creation_input_tokens` and `cache_read_input_tokens`, so `input_tokens` already excludes
cache tokens. That is the meaning the event schema uses, and the counts are copied as they
are.

## Streamed responses

With `"stream": true` the provider answers with server-sent events (`text/event-stream`). The
proxy passes each chunk to the caller as it arrives and scans the same bytes for three events:

| Stream event | What the proxy reads |
| --- | --- |
| `message_start` | `message.id` (the `event_id`), `message.model`, and the first counts in `message.usage` |
| `message_delta` | `usage`, with the same four count names as above. Each count that is present replaces the value seen so far. Also `delta.stop_reason` and `delta.stop_details`, for [refusals](#refusals) |
| `message_stop` | Nothing: it marks the stream as complete, and `latency_ms` ends here |

The provider's [Streaming messages](https://platform.claude.com/docs/en/build-with-claude/streaming)
page, checked on 2026-11-15, states that the counts in `message_delta` are cumulative, so they are
taken as totals and never added up. A `message_delta` may carry only `output_tokens`; the input
and cache counts then stay as `message_start` reported them. `ping`, content events and event
types the proxy does not know are ignored.

One event is recorded when the stream reaches `message_stop`.

### Unfinished streams

A stream that ends before `message_stop` because the caller hung up or the connection dropped is
recorded with `partial: true` and counted in `calls_partial` in the shutdown log line
(part of `calls_recorded`). A warning names the message id, nothing else. The event holds:

- the model from `message_start`, or the serving model if a `message_delta` with
  `usage.iterations` already arrived;
- the input and cache counts from `message_start`, which are exact;
- the latest output count seen. Before the final `message_delta` that is usually only the 1 to 3
  tokens in `message_start`, so the event undercounts output, never overcounts it;
- `latency_ms` up to the moment the stream ended.

Declined fallback attempts are not recorded for a partial stream: `usage.iterations` arrives in
the final `message_delta`, so they are usually unknown. A partial stream whose `message_delta`
already reported a refusal before any output follows the [refusal rule](#refusals).
Statements bill partial events as recorded and show how many each line includes; reconciliation
against the provider's usage report shows the missing output.

A stream that carried an `error` event stays skipped. Neither the provider's
[Streaming messages](https://platform.claude.com/docs/en/build-with-claude/streaming) page
(section "Error events") nor its [errors](https://platform.claude.com/docs/en/api/errors) page,
both checked on 2026-11-21, says whether input is billed when a stream ends in an error, so the
proxy does not charge tenants for it. A stream cut off before `message_start` arrived has
no message id or counts and is skipped as well.

## Fallback attempts

The provider can retry a call that a model declined on a fallback model, inside the same request.
The response is still one message with one `id`, but more than one model ran. The rules below
come from the provider's
[Refusals and fallback](https://platform.claude.com/docs/en/build-with-claude/refusals-and-fallback)
page, checked on 2026-11-16:

- `usage.iterations` lists every attempt with its own `model` and the four counts. A model that
  declined is a `message` entry; the model that produced the returned message is the
  `fallback_message` entry.
- The top-level `model` and `usage` counts describe only the attempt that produced the returned
  message. Tokens from different models are never summed into one field.
- Every attempt that produced output is billed separately, at the rates of the model that ran it,
  including one that declined partway through.
- An attempt that declined before any output is billed only when its refusal category is one of
  the billed ones. Its tokens are listed in `usage.iterations` either way.

The proxy records, for streamed and non-streamed calls alike:

| Attempt | Event | `event_id` |
| --- | --- | --- |
| The one that produced the returned message | Yes, from the top-level `model` and `usage`, as for any call | the message `id` |
| Declined after producing output (`message` entry with `output_tokens` above 0) | Yes, with the entry's own `model` and counts | `<message id>/attempt-<n>`, where `n` is the entry's position in `usage.iterations`, counted from 1 |
| Declined before any output (`message` entry with `output_tokens` of 0) | No, see below | |

All events of one call carry the same `tenant_id`, `feature` and `timestamp`. `latency_ms` is the
whole call's on the serving event and `0` on the others: the provider reports no duration per
attempt, and repeating the call's latency would count it several times in the hourly sums.

In a stream, the entries are read from the last `message_delta` that carries `usage.iterations`.
When the decline happened in the middle of the stream, `message_start` has already named the model
that declined, so the serving model is taken from the `fallback_message` entry.

`usage.iterations` is read only when it holds a `fallback_message` entry. Other features use the
same array for other things, and a `message` entry there is not a declined attempt.

**Not recorded: an attempt that declined before any output.** Whether the provider bills it
depends on its refusal category. The category is not in the usage block but in a `fallback`
block in `content`: `{"type": "fallback", "from": {"model": ...}, "to": {"model": ...},
"trigger": {"type": "refusal", "category": ...}}`, one block per hop that declined (in a stream,
a `content_block_start` and `content_block_stop` pair with no deltas). The
[Refusals](#refusals) rule could apply to these attempts once the provider's docs say which
`usage.iterations` entry each `fallback` block belongs to. Checked on 2026-11-20, they do not:

- The [Refusals and fallback](https://platform.claude.com/docs/en/build-with-claude/refusals-and-fallback)
  page says each handoff gets a `fallback` block and each earlier hop a `message` entry, but
  names no index, id or order that links the two.
- The provider's Go SDK (`anthropics/anthropic-sdk-go`, `betamessage.go` at `698c61f`, checked
  2026-11-20), whose types are generated from the API spec, says on
  `BetaFallbackMessageIterationUsage` that "a declined hop and the serving hop's earlier
  tool-loop iterations produce `message` entries". So counting `message` entries does not
  count declined hops once the serving model runs server tools.
- `from.model` echoes the model string the caller sent (an alias or a canonical id) when the
  declining hop is the requested model, so matching blocks to entries by model is not
  reliable either.

So the proxy does not decode `fallback` blocks and does not guess: such an attempt gives no
event and the proxy logs how many it left out. Where the provider billed one (category `bio`,
`frontier_llm` or `reasoning_extraction`), the tenant is under-billed by its tokens until
reconciliation shows the gap; nothing is over-billed.

**Checked: tool-loop iterations of the serving model.** The same SDK note means a `message` entry
with output can be the serving model's earlier tool-loop iteration rather than a declined hop.
The proxy records it as an attempt all the same. That is correct if the top-level counts cover
only the serving hop's last iteration, which is the `fallback_message` entry. If they cover the
whole hop, those iterations are billed twice, and the provider's page does not say which.
The proxy does not change any event over this. Instead it compares the top-level counts with the
`fallback_message` entry on every call that fell back. A call without server tools has one
iteration in the serving hop, so the two always match. When any of the four counts differ, the
call is recorded as usual, logged as a warning with the message id and both sets of counts (no
text), and counted in `fallback_usage_mismatches` in the shutdown log line. A non-zero count means
tenants are being over-billed for tool-using fallback calls; please open an issue if you see one.

## Refusals

A safety classifier can decline a call. The provider then answers `200` with
`stop_reason: "refusal"` and a `stop_details` object whose `category` names the policy area.
Per the provider's
[Refusals and fallback](https://platform.claude.com/docs/en/build-with-claude/refusals-and-fallback)
page, checked on 2026-11-20:

- A refusal after some output is billed: input and the output already produced.
- A refusal before any output is billed only when its category is `bio`, `frontier_llm` or
  `reasoning_extraction`. The other documented categories, `cyber` and `general_harms`, and a
  `null` category are not billed. The provider states this list may change.

So for a call whose returned attempt ended in a refusal with `output_tokens` of 0, the proxy
reads the category (from the top-level `stop_details`, or in a stream from `delta.stop_details`
of `message_delta`, next to `stop_reason`) and decides. The provider's docs show no streamed
refusal; the stream path comes from `MessageDeltaEventDelta` in the provider's Go SDK
(`anthropics/anthropic-sdk-go`, `message.go` at `cbcdbf6`, checked 2026-11-20), which has no
top-level `stop_details` on the event:

| Category | What happens | Counter in the shutdown log |
| --- | --- | --- |
| On the billed list | Recorded like any other call | `calls_recorded` |
| Documented but not on the list | Forwarded, not recorded, logged at info with the category | `refusals_unbilled` |
| Missing, `null` or not documented | Forwarded, not recorded, logged as a warning with the category | `refusals_unknown_category` |

A refusal with output above 0 is recorded whatever its category. Nothing in `content` is read
for this: the category comes from `stop_details` only. The category names a policy area, not
anything from the request, so it is logged.

The billed list is built in and replaced by `PROXY_BILLED_REFUSAL_CATEGORIES`, so a customer can
follow a change at the provider without a new proxy release. Entries must be lowercase letters,
digits or underscores, or the proxy refuses to start. A category on the replaced list is billed
even if the proxy does not know it, which covers a category the provider adds. The startup log
line shows the list in effect.

What can still go wrong: when the provider stops billing a category and the list has not caught
up, tenants are charged for those refusals; compare the date above with the provider page. A
category the provider starts billing lands under `refusals_unknown_category` and is under-billed
until the list is updated; the counter and reconciliation show it.

When every attempt of a fallback call was declined, the attempts that declined after producing
output are recorded as in [Fallback attempts](#fallback-attempts) even if the final refusal is not
billed.

## Chat completions

The OpenAI chat completions shape is served by many providers and self-hosted servers, so the
response does not say who served it. The `provider` label comes from configuration instead:

| `UPSTREAM_URL` host | `provider` |
| --- | --- |
| `api.openai.com` | `openai` |
| `api.anthropic.com` (the provider's OpenAI SDK compatibility layer) | `anthropic` |
| any other host, such as a gateway or a vLLM server | none: chat completions are forwarded and counted as skipped |

`CHAT_COMPLETIONS_PROVIDER` overrides the table, for example `CHAT_COMPLETIONS_PROVIDER=together`.
Its `A`-`Z` is lowercased, as ingest does with every provider, and the result must match
ingest's rule `^[a-z0-9._-]{1,256}$`: otherwise the proxy refuses to start, since ingest
would reject every chat completion event it sends. The error names the variable, not its value. The proxy never guesses a label for an
unknown host, because the label picks the price book entry. The Messages endpoint is always
labelled `anthropic`.

Such calls are unbilled, so when the host is unknown and `CHAT_COMPLETIONS_PROVIDER` is empty the
proxy logs one warning at startup that chat completions will be forwarded but not metered, naming
`CHAT_COMPLETIONS_PROVIDER` as the fix. It still starts, since it may be used only for
Messages through a gateway. Per call, these chat completions are counted as skipped and logged as
before.

For a non-streamed chat completion (`"object": "chat.completion"`):

| Event field | Source |
| --- | --- |
| `event_id` | response `id` for known provider hosts; for any other host, an id generated by the proxy (see below) |
| `tenant_id`, `feature` | `X-Meter-Tenant`, `X-Meter-Feature` |
| `provider` | as above |
| `model` | response `model` |
| `input_tokens` | `usage.prompt_tokens` minus `usage.prompt_tokens_details.cached_tokens` |
| `output_tokens` | `usage.completion_tokens` |
| `cache_read_tokens` | `usage.prompt_tokens_details.cached_tokens` (absent or `null` counts as 0) |
| `cache_write_tokens` | always 0, see below |

For an upstream host that is not in the table above, the proxy does not use the response `id`:
it generates `proxy-` followed by 32 random hex digits, once per response. The client
re-sends the same event on every retry, so retries still dedupe, while two calls whose server
returned the same `id` stay two events instead of the second being dropped as a `duplicate` or
refused as a `conflict`. This follows the host, not `CHAT_COMPLETIONS_PROVIDER`: a label set for
`api.openai.com` keeps the response `id`. The startup log line shows `chat_event_ids` as
`response` or `generated`. With a generated id, the response `id` is sent as `upstream_id`
in the event, so the event can still be traced to the server's own
logs. It is not part of dedupe. With the response `id` as `event_id`, `upstream_id` is not sent.
| `latency_ms`, `timestamp` | as for Messages calls |

The field names were checked on 2026-11-17 against the `ChatCompletion` and `CompletionUsage`
types that the [official OpenAI Python library](https://github.com/openai/openai-python) generates
from OpenAI's API spec (`src/openai/types/chat/chat_completion.py` and
`src/openai/types/completion_usage.py`); OpenAI's documentation site could not be reached from the
environment that wrote this. The provider's
[OpenAI SDK compatibility](https://platform.claude.com/docs/en/api/openai-sdk) page, checked the
same day, lists `usage.prompt_tokens` and `usage.completion_tokens` as supported and
`prompt_tokens_details` as always empty, since prompt caching is not offered there.

- **`prompt_tokens` includes cached tokens.** The spec describes `cached_tokens` as "cached tokens
  present in the prompt". The event schema keeps the two apart, so the proxy subtracts. A
  response with more cached tokens than prompt tokens is skipped rather than given a negative
  count.
- **`completion_tokens` includes reasoning tokens**, which the provider bills as output, and
  rejected prediction tokens, which the spec says are billed too. It is copied as it is.
- **`prompt_tokens_details.cache_write_tokens` is not read.** The spec calls it "the unadjusted
  number of prompt tokens written to cache" and does not say whether it is part of
  `prompt_tokens`. Leaving those tokens in `input_tokens` bills each token once whichever way it
  is, at the input rate. That is the rule; a provider that prices cache writes above
  input is under-billed by the difference until reconciliation shows it.
- **Audio and image tokens** are part of `prompt_tokens` and `completion_tokens` and are billed as
  text tokens. The event schema has no field for them.
- **`service_tier`** (flex, priority) changes the provider's price but is not recorded.

### Streamed chat completions

With `"stream": true` a chat completion arrives as server-sent events: one `data:` line per
`chat.completion.chunk`, then `data: [DONE]`. The server sends usage only when the request sets
`"stream_options": {"include_usage": true}`. It then adds one chunk just before `[DONE]` whose
`choices` is empty and whose `usage` is the `CompletionUsage` block for the whole request; every
other chunk has `"usage": null`. The proxy passes each chunk to the caller as it arrives and reads
that last chunk:

| Event field | Source |
| --- | --- |
| `event_id`, `upstream_id` | the chunk `id` (the same on every chunk), or a generated id for unknown hosts, as for non-streamed calls |
| `model` | the chunk `model` |
| `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens` | from `usage`, mapped exactly as in the table above |
| `latency_ms` | ends at `data: [DONE]` |

The proxy does not add `include_usage` to requests. It forwards requests unchanged, and
adding the option would also add a chunk with empty `choices` that the caller did not ask for,
which some client code does not expect. A stream without a usage chunk is forwarded and counted as
skipped with the reason `the caller did not set stream_options.include_usage`, so the gap shows in
the log and in `calls_skipped`. The official OpenAI SDKs need it set per request
(`stream_options={"include_usage": True}` in Python).

A stream that sent its usage chunk but ended before `data: [DONE]` is recorded with
`partial: true` and counted in `calls_partial`, as for [unfinished streams](#unfinished-streams).
OpenAI sends usage only in that last chunk, so the counts are the full ones; the flag is there for
servers that repeat running totals on every chunk, which would undercount. A stream that ended
before any usage chunk has no counts and is skipped. A chunk with a non-null `error` field makes the
stream skipped, as an `error` event does for Messages streams.

Memory stays bounded: only chunks whose data holds a `"usage"` or `"error"` key are decoded, and
never their `choices`. Completion text is inside a JSON string, where quotes are escaped, so it
cannot spell either key. A chunk over 64 KiB is not kept at all; a usage chunk is a few hundred
bytes. `TestChatStreamFirstByteIsNotDelayed` checks that time to first byte is unchanged.

The chunk and option names were checked on 2026-11-23 against `ChatCompletionChunk` and
`ChatCompletionStreamOptionsParam` in the [official OpenAI Python
library](https://github.com/openai/openai-python) (`src/openai/types/chat/chat_completion_chunk.py`
and `chat_completion_stream_options_param.py` at commit `f63f14b`), generated from OpenAI's API
spec. Both say the final usage chunk may be missing if the stream is interrupted.

## What is never recorded

- **Request and response bodies.** The response is decoded into a struct with only `type`, `id`,
  `model`, the four usage counts and, per entry of `usage.iterations`, its `type`, `model` and
  counts. A chat completion is decoded into `object`, `id`, `model`, `prompt_tokens`,
  `completion_tokens` and `cached_tokens`; `choices` is never decoded. Nothing else is kept, logged or sent. From a stream, only
  the data of `message_start` and `message_delta` events is decoded, and neither carries content.
  From a chat completion stream, only chunks with a `"usage"` or `"error"` key are decoded, into
  the same fields as above; their `choices` are not.
- **Provider keys.** The proxy forwards the caller's headers and never reads them. Log lines hold
  a method, a path without its query string, and a reason; no header values.
- **The ingest key** goes only to the metering service, never to the provider.

`TestCallThroughProxyReachesTheService` checks every byte sent to the service, and
`TestLogsNeverContainBodiesOrKeys` checks the log, for the prompt, the completion and the provider
key.

## Untagged calls

A call without `X-Meter-Tenant` is still forwarded unchanged and metered under the tenant in
`PROXY_DEFAULT_TENANT`, by default the reserved tenant `_unassigned`. This covers every
event of the call: streamed or not, Messages or chat completions, and declined fallback attempts.
Each such call logs `call metered under the default tenant` with its reason (never a header
value) and is counted in `calls_untagged` in the shutdown log line. `calls_untagged` is part of
`calls_recorded`, not added to it. The default tenant is never sent to the provider.

With `PROXY_DEFAULT_TENANT` set to empty, untagged calls are forwarded without metering and
counted as skipped. A value over 256 bytes, the `tenant_id` limit in ingest, stops
the proxy at startup.

## Calls that are forwarded but not metered

Metering never changes or fails a call. Each case below is forwarded exactly as the provider
answered, logged with its reason and counted (`calls_skipped` in the shutdown log line):

| Case | Why |
| --- | --- |
| No `X-Meter-Tenant` header, only while `PROXY_DEFAULT_TENANT` is set to empty | An event needs a tenant. By default such calls are metered under `_unassigned`, see [Untagged calls](#untagged-calls) |
| Chat completion with no provider label configured | The proxy does not guess one. See [Chat completions](#chat-completions) |
| Streamed chat completion without a usage chunk | The caller did not set `stream_options.include_usage`, and the proxy does not add it. See [Streamed chat completions](#streamed-chat-completions) |
| Chat completion with more cached than prompt tokens | The counts contradict each other |
| Stream that held an `error` event | The provider's docs do not say that its input is billed. A stream that ended early without one is recorded as partial, see [Unfinished streams](#unfinished-streams) |
| Stream that ended before `message_start` arrived | No message id or counts were seen |
| Stream without `event:` lines, or with a usage event over 1 MiB | The proxy finds usage events by their event name |
| Compressed stream (`Content-Encoding` set) | The proxy cannot scan it |
| `200` that is neither JSON nor an event stream, or has no `id`, `model` and `usage` (for a chat completion: no `prompt_tokens` or `completion_tokens`) | Nothing to read |
| Response larger than 16 MiB | Capture limit, see below |
| JSON response with a `Content-Encoding` other than gzip | The proxy cannot read it |
| Caller disconnected before the end of a non-streamed response | The usage block was never seen |

Not counted, because they carry no usage: provider errors (any status other than `200`) and every
other path, such as `/v1/messages/count_tokens`. The Message Batches API returns its usage later
through the batch results, so batch calls are not metered.

## Failure behaviour

| Failure | Result for the caller |
| --- | --- |
| Metering service down or slow | None. Events queue in the client library, which retries in the background and drops the oldest when its queue is full ([client.md](client.md)) |
| Ingest key revoked | None. Events are counted as rejected |
| Two calls given the same event id | None. Ingest refuses the second as a `conflict`; it is counted in `calls_conflict` in the shutdown log line and its id is logged ([client.md](client.md#conflicts)) |
| Provider unreachable | `502` from the proxy, since there is no answer to forward |
| Proxy stops (SIGTERM) | In-flight calls finish (up to `PROXY_SHUTDOWN_GRACE`, 15 s by default), then queued events are sent (up to 10 s). A call still running at the deadline is cut off; see [Shutdown](#shutdown) |
| Provider starts answering before the request body is fully forwarded | None. The proxy serves each request in full duplex, so the body keeps flowing while the response streams back. By default Go's HTTP/1 server closes the request body once the response starts, which would make the transport drop the upstream connection and cut the stream off |

## Shutdown

On `SIGTERM` or `SIGINT` the proxy:

1. closes its listener, so new calls fail to connect and the app retries them against another
   instance;
2. gives in-flight calls up to `PROXY_SHUTDOWN_GRACE` (default `15s`) to finish;
3. cuts off the calls still running at the deadline by cancelling them, which closes their
   upstream connection, and waits up to 2 seconds for their handlers to return;
4. only then closes the metering client, which gets 10 seconds to send every queued event.

A streamed Messages call cut off in step 3 after `message_start` is recorded as partial, exactly
like a stream whose caller hung up ([Unfinished streams](#unfinished-streams)): exact input
counts, the output seen so far. A non-streamed call cut off before its body ended carries no
usage block and is counted as skipped. A warning at the deadline logs how many calls were cut off.

The whole sequence must fit inside the time the orchestrator waits before `SIGKILL`. In
Kubernetes, set

```
terminationGracePeriodSeconds >= PROXY_SHUTDOWN_GRACE + 10 s (sending events) + 2 s (cut-off wait) + preStop time
```

The defaults (15 + 10 + 2 = 27 s) fit the Kubernetes default of 30 seconds. To let long streams
finish, raise both together, for example `PROXY_SHUTDOWN_GRACE=10m` with
`terminationGracePeriodSeconds: 630`. A shorter orchestrator timeout kills the proxy before the
queued events are sent, and they are lost.

## Decisions and tradeoffs

- **`httputil.ReverseProxy` from the standard library**, not a hand-written forwarder. It already
  handles hop-by-hop headers, cancellation and flushing of streamed responses. No new dependency.
- **The usage block is read from a copy, after the response was forwarded.** Bytes go to the
  caller as they arrive and a copy is kept in memory; the JSON is decoded only once the last byte
  was written. The alternative, buffering the whole response and then forwarding it, would add the
  full generation time to time-to-first-byte. The cost is memory: up to one response per in-flight
  call, capped at 16 MiB each. A streaming JSON scanner would remove the copy and is worth doing
  if memory shows up in practice.
- **A stream is scanned as it passes, not copied.** The scanner keeps the current line up to 128
  bytes, enough to read an `event:` name, and the full data of usage events only. Memory per
  streamed call stays in the kilobytes however long the answer is, and no chunk is held back, so
  time to first byte is the provider's (`TestStreamFirstByteIsNotDelayed`). The cost is a
  dependency on the provider's framing: the `event:` line must come before its `data:` line, as
  the provider sends it. A stream framed differently is forwarded and counted as skipped.
- **An unfinished stream is recorded as partial, not skipped**. Before `message_stop`
  the proxy has exact input counts, but the output count is usually the 1 to 3 tokens in
  `message_start`, so an event understates output by an unknown amount. Skipping loses the
  input cost as well. Recording without a marker would make an undercount look like a
  complete call. So the event carries `partial: true`, statements bill it as recorded (it can
  only undercount) and show how many partial calls each line includes, and reconciliation
  shows the missing output. A stream that ended in an `error` event stays skipped: the
  provider's docs, checked on 2026-11-21, do not say that its input is billed.
- **A missing tenant header never fails the call**. Rejecting would let a metering mistake
  break the product. Such calls are metered under the reserved tenant `_unassigned`
  (`PROXY_DEFAULT_TENANT`, empty means skip), so the cost shows on the dashboard as lost margin
  instead of disappearing. Unset and empty differ on purpose: the safe default needs no setting,
  and an org that prefers the old behaviour can still choose it. The `proxy` package itself
  defaults to skipping (`Config.DefaultTenant` empty), so embedding it never invents a tenant;
  only the `lumecount-proxy` command applies `_unassigned`.
  Statements leave `_unassigned` out, since nobody can be invoiced for it. Leaving the header
  off cannot be used to cheat: only the org's own backend calls the proxy, and an org that wants
  to hide usage can skip the proxy altogether. Reconciliation against the provider's report is
  the check on complete metering.
- **Loopback listen address by default.** The proxy does not authenticate callers: anyone who can
  reach it can send usage for any tenant under the org's ingest key. It holds no provider key, so
  it cannot be used to make free LLM calls. Set `LISTEN_ADDR` to expose it to other containers or
  hosts on a private network.
- **A declined attempt gets the message id plus its position, `<message id>/attempt-<n>`.** The
  attempts of a call share one message id, and the service dedupes on `event_id`, so each needs
  its own. The serving attempt keeps the bare message id: a call without a fallback has the same
  id as before, and a response seen by an older proxy dedupes against the same call seen by a
  newer one. The position in `usage.iterations` is the only per-attempt value the provider gives
  that is the same every time the response is read; a hash of the counts would also be stable but
  says nothing to someone reading a statement.
- **`event_id` is the provider's message id.** It is unique per call and identical if the same
  response is ever seen twice, so no id has to be invented. The service treats ids as unique per
  org. Chat completions also use the response `id` as it is, without a provider prefix: the
  hosted providers' ids differ in shape (`msg_...`, `chatcmpl-...`) and are unique per call, and a
  prefix would not help a self-hosted server whose ids repeat, since those repeat under one
  provider label. Other hosts get an id generated by the proxy (once per response, reused on
  retries), because a repeated server id would leave the second call unbilled as a
  `duplicate` or `conflict`. The cost is that a response seen twice by the proxy is no longer
  deduped and the id no longer points to the server's logs. Conflicts are also counted, since only two
  calls sharing an id cause one: `calls_conflict` in the shutdown log line, with the ids logged by
  the client library when ingest answers.
- **The chat completions provider label is configured, never guessed**. A wrong label puts
  usage on the wrong price book entry and looks correct; a skipped call is in the log, the counter
  and reconciliation. Known provider hosts get their label without a setting, so the common case
  needs no configuration.
- **Compressed responses are forwarded compressed.** If the caller asked for gzip, the proxy keeps
  the provider's bytes and decompresses only its own copy.
