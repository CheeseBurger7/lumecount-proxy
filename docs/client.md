# Go client library

`client/` records usage events from a Go program and delivers them to the Lumecount metering
service in the background. The [capture proxy](proxy.md) sends through it.

The one rule it is built around: **metering must never slow down or fail the LLM call it
describes.** `Record` only puts the event in an in-memory queue. It does no I/O, takes no context
and returns no error.

```go
import "github.com/CheeseBurger7/lumecount-proxy/client"

c, err := client.New("https://meter.example.com", os.Getenv("METER_INGEST_KEY"))
if err != nil {
    return err // bad endpoint or empty key; nothing was started
}
defer func() {
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    _ = c.Close(ctx) // sends what is queued
}()

// After each LLM call:
c.Record(client.Event{
    EventID:  resp.ID, // stable per call, so a retry dedupes
    TenantID: "tenant-a",
    Provider: "anthropic",
    Model:    resp.Model,
    Feature:  "chat",
    InputTokens: 100, OutputTokens: 50,
    LatencyMs: 420,
})
```

The key needs the `ingest` scope, created in the Lumecount dashboard. `Event` has the fields of the
ingest API with the same rules; a zero `Timestamp` is
set to the time of the `Record` call. `Partial` is left out of the request when false, and
`UpstreamID` when empty, so a client that never sets them also works with a service older than
the fields. The client does not validate events itself. The service
does, and a refused event is counted in `Stats().Rejected`, or in `Stats().Conflicts` when it
was refused as a conflict.

## How delivery works

One goroutine per client takes events off the queue and posts them to `POST /v1/events/batch`.

| Step | Behaviour |
|---|---|
| Batching | A batch goes out as soon as `batch size` events are waiting, or after the flush interval for a partial batch |
| Service answers `200` | Each event's result is counted: `created` and `duplicate` as sent, `invalid` as rejected, `conflict` as a conflict, with the conflicting event ids logged as a warning. Nothing is retried, because every per-event result is final |
| `429`, `408`, `5xx` or no answer | The same batch is sent again after a wait. The wait starts at the minimum backoff and doubles per attempt up to the maximum, minus up to half at random. A `Retry-After` header in seconds is honoured if it is longer (capped at one minute) |
| Any other status (`400`, `401`, `403`, `413`) | The batch is counted as rejected and not retried: the same bytes with the same key would get the same answer |
| Queue full | The **oldest** queued event is dropped to make room and counted in `Dropped` |
| `Close(ctx)` | Stops accepting events, sends everything queued, and returns. If `ctx` ends first, the unsent events are counted as dropped and `Close` returns an error |

Retrying is safe because ingestion is idempotent on `event_id`: a batch that was stored but whose
answer was lost comes back as `duplicate` on the next attempt.

## Options

| Option | Default | Meaning |
|---|---|---|
| `WithQueueSize(n)` | 10000 | Events that may wait in memory. The memory bound of the client |
| `WithBatchSize(n)` | 100 | Events per request, at most 500 (the service limit) |
| `WithFlushInterval(d)` | 1s | Longest a partial batch waits |
| `WithBackoff(min, max)` | 200ms, 30s | First and longest wait between retries |
| `WithHTTPClient(h)` | 10s timeout | Transport, proxy and TLS settings |
| `WithLogger(l)` | discard | Where delivery problems are logged |

`Stats()` returns `Queued`, `Sent`, `Rejected`, `Conflicts` and `Dropped`. Once `Close` has
returned, every recorded event is in exactly one of the last four.

## Conflicts

The service answers `conflict` when the org already has an event with the same `event_id` and
different fields. A retry never causes one, because a retry re-sends the same event, which comes
back as `duplicate`. A conflict therefore means two different calls were given the same id, by a
server that repeats ids, a provider that changed its ids or a bug in the caller. The second
call is not billed.

So conflicts are counted apart from invalid events in `Stats().Conflicts`, and each batch that
had any logs one warning with the conflicting `event_ids`. Only the ids are logged: they are
enough to find both calls in the service and in the caller's own logs, and no other event field
is needed for that. A batch holds at most 500 events, which bounds the line.

Not caught: two calls that share an id and also have identical fields look like a retry and are
stored once as `duplicate`.

## Decisions and tradeoffs

- **`Record` cannot fail, so loss is visible only in `Stats` and the log.** The alternative,
  returning an error or blocking when the queue is full, would push metering failures into the
  request path of the customer's product. A caller that needs to know polls `Stats().Dropped`.
  The telemetry task can export it as a metric.
- **Drop the oldest, not the newest.** In a long outage the queue ends up holding the most recent
  events. Dropping the newest would be equally lossy; oldest-first keeps what is most likely still
  relevant to a live dashboard. Either way the monthly
  reconciliation against the provider's report shows the gap.
- **A batch is retried without an attempt limit.** The bound on memory is the queue, not a retry
  count. While one batch is being retried, new events wait in the queue, so an outage shorter than
  the time it takes to fill the queue loses nothing. With an attempt limit, an outage longer than
  a few backoff steps would throw away batch after batch that the queue had room to keep. The cost
  is that one batch can stay in flight for the whole outage, and `Close` needs a deadline.
- **One worker, one request at a time.** Order is kept and a struggling service gets no more than
  one connection per client. At the default batch size and the service's default rate limit
  (100 requests per second per key) that is far more throughput than one process produces.
- **Events are lost if the process dies.** The queue is memory only. A disk spool would survive a
  crash but adds files, fsync and cleanup to a library whose job is to stay out of the way.
- **No dependencies outside the standard library**, so importing the client does not pull the
  server's dependencies into a customer's build.
- **Nothing sensitive is logged.** Log lines carry counts, HTTP status and the attempt number.
  They never include the API key, the endpoint, or any event field.
- **A `200` whose body cannot be read counts the batch as sent.** The service only answers `200`
  after it has processed every event, so re-sending would only produce duplicates.

## Tests

- `client/client_test.go`, against an `httptest` server: the request path, key header and JSON
  shape; a full batch goes out at once and a partial one after the interval; retries with growing
  backoff on `5xx`, `408` and transport errors; `Retry-After` on `429`; no retry on `400`, `401`,
  `403`, `404`, `413`; per-event results counted; `Record` returning immediately and dropping the
  oldest while the service hangs; concurrent `Record` calls (no event lost or sent twice); `Close`
  flushing, giving up at its deadline, and aborting a hanging request; and that the key, endpoint
  and event fields never reach the log.
- `client/queue_test.go`: FIFO order, drop-oldest and wrap-around of the ring buffer.
- `proxy/e2e_test.go`: the proxy and this client together against a stand-in for the batch
  endpoint that rejects unknown fields, checking every byte the service is sent.
- Contract tests that run this client against the service's real router, auth middleware and
  batch handler live in the service's own repository, so a JSON field that drifts between client
  and service fails there.

## Wallet calls

`client.Wallets` calls the prepaid credit routes with a key that has
the `wallets` scope. Unlike `Record`, each call is synchronous and returns an error: the app must
know whether credits were held before it starts a billable action.

```go
w, err := client.NewWallets("https://meter.example.com", os.Getenv("METER_WALLETS_KEY"))
if err != nil {
    return err
}

// After a payment: grant once per payment id.
_, err = w.Grant(ctx, userID, 500, paymentID, "starter pack")

// Before an action: hold the most it can cost.
hold, err := w.Reserve(ctx, userID, maxCost, requestID, 0) // 0: the 15 minute default TTL
switch {
case errors.Is(err, client.ErrInsufficientCredits):
    return errOfferTopUp
case err != nil:
    return err // fail closed: do not run the action
}

cost, runErr := runAction()
if runErr != nil {
    _, _ = w.Release(ctx, hold.ID)
    return runErr
}
// Commit what it actually cost; the rest goes back to the balance.
_, err = w.Commit(ctx, hold.ID, cost, eventID)
```

| Call | Route |
|---|---|
| `Grant(ctx, tenant, amount, idempotencyKey, note)` | `POST /v1/wallets/{tenant}/grants` |
| `Reserve(ctx, tenant, amount, idempotencyKey, ttl)` | `POST /v1/holds` |
| `Commit(ctx, holdID, amount, eventIDs...)` | `POST /v1/holds/{id}/commit` |
| `Release(ctx, holdID)` | `POST /v1/holds/{id}/release` |
| `Balance(ctx, tenant)` | `GET /v1/wallets/{tenant}`; a `404` for a tenant without a wallet is returned as balance 0 |

Errors work with `errors.Is`: `ErrInsufficientCredits` (402; `*InsufficientCreditsError` has the
balance and the amount needed), `ErrHoldExpired` (place a new hold), `ErrCommitExceedsHold`,
`ErrIdempotencyConflict`, `ErrHoldSettled` and `ErrHoldNotFound`. Any other answer is an
`*APIError` with the status and the service's error code.

Network errors, `408`, `429` and `5xx` are retried with jittered backoff (100 ms doubling to 2 s,
4 attempts in total by default; `WithWalletBackoff`, `WithWalletMaxAttempts`), always resending the
same body, so the idempotency key makes a retry safe. The caller's context bounds the whole call.
When a call still fails, refuse the billable action: an outage must stop paid features, never give
usage away. `Wallets` starts no goroutines and needs no `Close`.
