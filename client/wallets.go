package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Wallets calls the service's prepaid credit routes (docs/client.md) with an
// API key that has the wallets scope. Unlike Record, every call is synchronous and
// returns an error, because the caller must know whether credits were held
// before it starts a billable action.
//
// Network errors, 408, 429 and 5xx answers are retried with backoff, resending
// the same request (and so the same idempotency key), until the call
// succeeds, the attempts run out or ctx ends. When a call still fails, refuse
// the billable action: fail closed.
//
// Wallets is safe for concurrent use and starts no goroutines.
type Wallets struct {
	base        string
	key         string
	http        *http.Client
	minBackoff  time.Duration
	maxBackoff  time.Duration
	maxAttempts int
	sleep       func(ctx context.Context, d time.Duration) bool
}

// WalletOption configures Wallets.
type WalletOption func(*Wallets)

// WithWalletHTTPClient sets the transport. The default has a 10 s timeout.
func WithWalletHTTPClient(h *http.Client) WalletOption { return func(w *Wallets) { w.http = h } }

// WithWalletBackoff sets the first and longest wait between retries
// (default 100 ms and 2 s; holds sit in a request path, so waits are short).
func WithWalletBackoff(minWait, maxWait time.Duration) WalletOption {
	return func(w *Wallets) { w.minBackoff, w.maxBackoff = minWait, maxWait }
}

// WithWalletMaxAttempts sets how many times one call is tried in total
// (default 4). 1 turns retries off.
func WithWalletMaxAttempts(n int) WalletOption { return func(w *Wallets) { w.maxAttempts = n } }

// NewWallets returns a wallet client for the service at endpoint, for example
// "https://meter.example.com", using a key with the wallets scope.
func NewWallets(endpoint, key string, opts ...WalletOption) (*Wallets, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("client: invalid endpoint: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("client: endpoint must be an http or https URL with a host")
	}
	if key == "" {
		return nil, errors.New("client: key is required")
	}
	w := &Wallets{
		base: strings.TrimRight(endpoint, "/"), key: key,
		http:       &http.Client{Timeout: defaultHTTPTimeout},
		minBackoff: 100 * time.Millisecond, maxBackoff: 2 * time.Second, maxAttempts: 4,
		sleep: sleepContext,
	}
	for _, opt := range opts {
		opt(w)
	}
	switch {
	case w.http == nil:
		return nil, errors.New("client: HTTP client must not be nil")
	case w.minBackoff <= 0 || w.maxBackoff < w.minBackoff:
		return nil, errors.New("client: backoff must be positive, with max >= min")
	case w.maxAttempts < 1:
		return nil, errors.New("client: max attempts must be at least 1")
	}
	return w, nil
}

// Errors the wallet calls return. Test with errors.Is; *APIError and
// *InsufficientCreditsError carry the details.
var (
	// ErrInsufficientCredits: the balance is short of the hold (402). Refuse
	// the action or offer a top-up.
	ErrInsufficientCredits = errors.New("client: insufficient credits")
	// ErrHoldExpired: the hold expired before the commit (409). Place a new
	// hold.
	ErrHoldExpired = errors.New("client: hold expired")
	// ErrCommitExceedsHold: a commit asked for more than was held (422).
	ErrCommitExceedsHold = errors.New("client: commit exceeds hold")
	// ErrIdempotencyConflict: the idempotency key was used with a different
	// payload (409).
	ErrIdempotencyConflict = errors.New("client: idempotency key reused with a different payload")
	// ErrHoldSettled: the hold was already settled the other way (409).
	ErrHoldSettled = errors.New("client: hold already settled")
	// ErrHoldNotFound: no such hold in this org (404).
	ErrHoldNotFound = errors.New("client: hold not found")
)

// APIError is a non-2xx answer from a wallet route other than 402.
type APIError struct {
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("client: wallet API %d %s: %s", e.Status, e.Code, e.Message)
}

// Is maps the service's error codes to the Err values above.
func (e *APIError) Is(target error) bool {
	switch e.Code {
	case "hold_expired":
		return target == ErrHoldExpired
	case "commit_exceeds_hold":
		return target == ErrCommitExceedsHold
	case "idempotency_conflict":
		return target == ErrIdempotencyConflict
	case "hold_settled":
		return target == ErrHoldSettled
	case "hold_not_found":
		return target == ErrHoldNotFound
	}
	return false
}

// InsufficientCreditsError is a 402: the balance and what the hold needed.
// errors.Is(err, ErrInsufficientCredits) is true for it.
type InsufficientCreditsError struct {
	Balance int64
	Needed  int64
}

func (e *InsufficientCreditsError) Error() string {
	return fmt.Sprintf("client: insufficient credits: balance %d, needed %d", e.Balance, e.Needed)
}

// Is reports ErrInsufficientCredits.
func (e *InsufficientCreditsError) Is(target error) bool { return target == ErrInsufficientCredits }

// Entry is a ledger entry.
type Entry struct {
	ID             string    `json:"id"`
	TenantID       string    `json:"tenant_id"`
	Kind           string    `json:"kind"`
	Amount         int64     `json:"amount"`
	HoldID         string    `json:"hold_id,omitempty"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
	EventIDs       []string  `json:"event_ids"`
	Note           string    `json:"note"`
	CreatedBy      string    `json:"created_by"`
	CreatedAt      time.Time `json:"created_at"`
}

// Hold is credits set aside for one action.
type Hold struct {
	ID              string     `json:"id"`
	TenantID        string     `json:"tenant_id"`
	Amount          int64      `json:"amount"`
	Status          string     `json:"status"`
	CommittedAmount *int64     `json:"committed_amount,omitempty"`
	TTLSeconds      int        `json:"ttl_seconds"`
	ExpiresAt       time.Time  `json:"expires_at"`
	CreatedAt       time.Time  `json:"created_at"`
	SettledAt       *time.Time `json:"settled_at,omitempty"`
}

// Balance is a tenant's wallet.
type Balance struct {
	TenantID        string `json:"tenant_id"`
	Unit            string `json:"unit"`
	UnitValueMicros *int64 `json:"unit_value_micros,omitempty"`
	Balance         int64  `json:"balance"`
	Held            int64  `json:"held"`
}

// Grant adds amount credits to the tenant's wallet. Use a stable
// idempotencyKey, such as the payment id, so a retry grants once.
func (w *Wallets) Grant(ctx context.Context, tenantID string, amount int64, idempotencyKey, note string) (Entry, error) {
	var e Entry
	body := map[string]any{"amount": amount, "idempotency_key": idempotencyKey, "note": note}
	err := w.do(ctx, http.MethodPost, "/v1/wallets/"+url.PathEscape(tenantID)+"/grants", body, &e)
	return e, err
}

// Reserve places a hold of amount credits for ttl (zero means the service
// default, 15 minutes). Hold the most the action can cost and commit what it
// actually cost. A short balance is an *InsufficientCreditsError.
func (w *Wallets) Reserve(ctx context.Context, tenantID string, amount int64, idempotencyKey string, ttl time.Duration) (Hold, error) {
	body := map[string]any{"tenant_id": tenantID, "amount": amount, "idempotency_key": idempotencyKey}
	if ttl > 0 {
		body["ttl_seconds"] = int64((ttl + time.Second - 1) / time.Second)
	}
	var h Hold
	err := w.do(ctx, http.MethodPost, "/v1/holds", body, &h)
	return h, err
}

// Commit spends amount (at most the held amount) and returns the rest to the
// balance. eventIDs optionally name the usage events the credits paid for.
func (w *Wallets) Commit(ctx context.Context, holdID string, amount int64, eventIDs ...string) (Hold, error) {
	body := map[string]any{"amount": amount}
	if len(eventIDs) > 0 {
		body["event_ids"] = eventIDs
	}
	var h Hold
	err := w.do(ctx, http.MethodPost, "/v1/holds/"+url.PathEscape(holdID)+"/commit", body, &h)
	return h, err
}

// Release returns the whole hold to the balance, for an action that did not
// happen.
func (w *Wallets) Release(ctx context.Context, holdID string) (Hold, error) {
	var h Hold
	err := w.do(ctx, http.MethodPost, "/v1/holds/"+url.PathEscape(holdID)+"/release", nil, &h)
	return h, err
}

// Balance reads the tenant's wallet. The service answers 404
// wallet_not_found for a tenant without one, which Balance returns as a zero
// balance in the default unit, "credits".
func (w *Wallets) Balance(ctx context.Context, tenantID string) (Balance, error) {
	var b Balance
	err := w.do(ctx, http.MethodGet, "/v1/wallets/"+url.PathEscape(tenantID), nil, &b)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Code == "wallet_not_found" {
		return Balance{TenantID: tenantID, Unit: "credits"}, nil
	}
	return b, err
}

// do sends one request, retrying transient failures with the same body.
func (w *Wallets) do(ctx context.Context, method, path string, body, out any) error {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return fmt.Errorf("client: encode request: %w", err)
		}
	}
	var last error
	for attempt := range w.maxAttempts {
		if attempt > 0 && !w.sleep(ctx, w.backoff(attempt-1)) {
			return fmt.Errorf("client: %w (last error: %v)", ctx.Err(), last)
		}
		retry, err := w.once(ctx, method, path, payload, out)
		if err == nil || !retry {
			return err
		}
		last = err
		if ctx.Err() != nil {
			return fmt.Errorf("client: %w (last error: %v)", ctx.Err(), last)
		}
	}
	return last
}

func (w *Wallets) once(ctx context.Context, method, path string, payload []byte, out any) (retry bool, err error) {
	var rd io.Reader
	if payload != nil {
		rd = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, w.base+path, rd)
	if err != nil {
		return false, fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+w.key)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := w.http.Do(req)
	if err != nil {
		return true, fmt.Errorf("client: wallet request failed: %s", redact(err))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return true, fmt.Errorf("client: read wallet answer: %s", redact(err))
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err := json.Unmarshal(raw, out); err != nil {
			return false, fmt.Errorf("client: decode wallet answer: %w", err)
		}
		return false, nil
	}
	var e struct {
		Code    string `json:"error"`
		Message string `json:"message"`
		Balance int64  `json:"balance"`
		Needed  int64  `json:"needed"`
	}
	_ = json.Unmarshal(raw, &e)
	if resp.StatusCode == http.StatusPaymentRequired {
		return false, &InsufficientCreditsError{Balance: e.Balance, Needed: e.Needed}
	}
	transient := resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
	return transient, &APIError{Status: resp.StatusCode, Code: e.Code, Message: e.Message}
}

// backoff uses the same jittered doubling as the event client.
func (w *Wallets) backoff(attempt int) time.Duration {
	c := Client{minBackoff: w.minBackoff, maxBackoff: w.maxBackoff}
	return c.backoff(attempt)
}
