# lumecount-proxy

The customer-side half of [Lumecount](https://lumecount.com), LLM usage metering for teams that
bill their own customers for AI features. This repository holds:

- **`lumecount-proxy`**, a small HTTP proxy you run next to your app. Point your Anthropic or
  OpenAI SDK's base URL at it: it forwards every call unchanged with your own provider key, reads
  the token counts from the response and sends one usage event per call, tagged with your
  customer (tenant) and feature, to the Lumecount metering service.
- **`client`**, the Go library the proxy sends through. Use it directly to record usage from Go
  code without the proxy, and to call the prepaid credit (wallet) routes.
- **`proxy`** and **`provider`**, the packages the command is built from, if you want to embed
  the proxy in your own Go program.

It is one Go module with no dependencies outside the standard library, licensed under
Apache 2.0.

## What leaves your network

Only token counts and the tags you set leave your network: tenant, feature, provider, model,
the four token counts, latency, a timestamp and the provider's response id. **Never prompts, never
completions, never provider keys.**

- The proxy runs in your environment. Your provider key goes from your app through the proxy to
  the provider and nowhere else; the proxy forwards headers without reading them.
- Responses are forwarded to your app as they arrive. The proxy decodes only the usage fields
  from its own copy: `content` and `choices`, where the text travels, are never decoded, logged or
  sent.
- Log lines hold a method, a path without its query string, counts and reasons; no header values
  and no bodies.
- Metering never fails or slows a call. If the metering service is down, calls go through as
  usual and events wait in a bounded in-memory queue.

`TestCallThroughProxyReachesTheService` checks every byte the metering service is sent, and
`TestLogsNeverContainBodiesOrKeys` checks the log, for the prompt, the completion and the provider
key. You can read every line of what runs in your network here.

## Install

Release binaries for Linux, macOS and Windows (amd64 and arm64) with a `SHA256SUMS` file, and a
container image, will be published from tags of this repository once released:

```sh
# Go 1.26 or later
go install github.com/CheeseBurger7/lumecount-proxy/cmd/lumecount-proxy@v0.1.0

# Container image (once released)
docker pull ghcr.io/cheeseburger7/lumecount-proxy:v0.1.0
```

Builds are reproducible: the same tag and Go toolchain give byte-identical binaries, so you can
rebuild a release yourself and compare checksums. See [Build a release](docs/proxy.md#build-a-release).

## Run it

Create an API key with the `ingest` scope on the Lumecount dashboard, then:

```sh
export METER_ENDPOINT='https://<your Lumecount endpoint>'
export METER_INGEST_KEY='lum_ingest_...'
lumecount-proxy                 # listens on 127.0.0.1:8081, forwards to https://api.anthropic.com
```

In a container, listen on all interfaces inside the container and publish the port on loopback
only, because the proxy has no authentication of its own:

```sh
docker run --rm -p 127.0.0.1:8081:8081 -e LISTEN_ADDR=0.0.0.0:8081 \
  -e METER_ENDPOINT -e METER_INGEST_KEY ghcr.io/cheeseburger7/lumecount-proxy:v0.1.0
```

In Kubernetes, run it as a sidecar: it shares the app's network namespace, so the loopback default
is right.

### Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `METER_ENDPOINT` | required | Base URL of the metering service |
| `METER_INGEST_KEY` | required | API key with the `ingest` scope |
| `UPSTREAM_URL` | `https://api.anthropic.com` | Provider base URL the proxy forwards to, for example `https://api.openai.com` |
| `LISTEN_ADDR` | `127.0.0.1:8081` | Listen address |
| `CHAT_COMPLETIONS_PROVIDER` | from the upstream host | `provider` label on chat completion events. Needed for any upstream other than `api.openai.com` or `api.anthropic.com` |
| `PROXY_DEFAULT_TENANT` | `_unassigned` | Tenant for calls without `X-Meter-Tenant`. Set to empty to forward those calls without metering |
| `PROXY_BILLED_REFUSAL_CATEGORIES` | `bio,frontier_llm,reasoning_extraction` | Refusal categories the provider bills before any output |
| `PROXY_SHUTDOWN_GRACE` | `15s` | How long in-flight calls get to finish after `SIGTERM` |

| Request header | Meaning |
| --- | --- |
| `X-Meter-Tenant` | Your customer the call is billed to (`tenant_id`) |
| `X-Meter-Feature` | Optional product feature label |

Both headers are removed before the request goes to the provider. `GET /healthz` is answered by
the proxy itself. `lumecount-proxy -version` prints the version.

## Use it from your SDK

Set the SDK's base URL to the proxy and add the two headers. Everything else stays as it is.

Anthropic, Python:

```python
import anthropic

client = anthropic.Anthropic(
    base_url="http://127.0.0.1:8081",
    default_headers={"X-Meter-Tenant": "tenant-a", "X-Meter-Feature": "chat"},
)
msg = client.messages.create(
    model="claude-opus-5-5", max_tokens=256,
    messages=[{"role": "user", "content": "Hello"}],
    extra_headers={"X-Meter-Tenant": customer_id},  # per request, overrides the default
)
```

Anthropic, TypeScript:

```ts
import Anthropic from "@anthropic-ai/sdk";

const client = new Anthropic({
  baseURL: "http://127.0.0.1:8081",
  defaultHeaders: { "X-Meter-Tenant": "tenant-a", "X-Meter-Feature": "chat" },
});
```

OpenAI-compatible chat completions, Python (run the proxy with
`UPSTREAM_URL=https://api.openai.com`):

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:8081/v1",
    default_headers={"X-Meter-Tenant": "tenant-a", "X-Meter-Feature": "chat"},
)
stream = client.chat.completions.create(
    model="gpt-5", messages=[{"role": "user", "content": "Hello"}],
    stream=True,
    stream_options={"include_usage": True},  # required to meter a streamed chat completion
)
```

With `curl`:

```sh
curl http://127.0.0.1:8081/v1/messages \
  -H "x-api-key: $ANTHROPIC_API_KEY" -H 'anthropic-version: 2023-06-01' \
  -H 'content-type: application/json' \
  -H 'X-Meter-Tenant: tenant-a' -H 'X-Meter-Feature: chat' \
  -d '{"model": "claude-opus-5-5", "max_tokens": 256,
       "messages": [{"role": "user", "content": "Hello"}]}'
```

Metered today: Anthropic Messages (`POST /v1/messages`) and OpenAI-compatible chat completions
(`POST /v1/chat/completions`), streamed or not. Every other path is forwarded without metering.

## Record usage from Go without the proxy

```go
import "github.com/CheeseBurger7/lumecount-proxy/client"

c, err := client.New(os.Getenv("METER_ENDPOINT"), os.Getenv("METER_INGEST_KEY"))
if err != nil {
    return err
}
defer func() {
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    _ = c.Close(ctx) // sends what is queued
}()

// After each LLM call. Record never blocks and never returns an error.
c.Record(client.Event{
    EventID: resp.ID, TenantID: "tenant-a", Provider: "anthropic", Model: resp.Model,
    Feature: "chat", InputTokens: 100, OutputTokens: 50, LatencyMs: 420,
})
```

## Documentation

- [docs/proxy.md](docs/proxy.md): what is recorded and from which response fields, streams,
  fallback attempts, refusals, chat completions, untagged calls, failure and shutdown behaviour,
  and the design decisions behind them.
- [docs/client.md](docs/client.md): batching, retries and delivery guarantees of the client
  library, and the wallet calls.

## Development

```sh
make build   # bin/lumecount-proxy
make test    # go test -race ./...
make lint    # gofmt, go vet, golangci-lint
make dist VERSION=v0.1.0   # reproducible release binaries and SHA256SUMS in dist/v0.1.0
```

The Lumecount metering service itself is developed in a separate private repository, which runs
contract tests against each version of this module.

## Security

Please report vulnerabilities privately to security@lumecount.com rather than in a public issue.

## Licence

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
