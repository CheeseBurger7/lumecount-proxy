package client_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CheeseBurger7/lumecount-proxy/client"
)

func fastWallets(t *testing.T, url string, opts ...client.WalletOption) *client.Wallets {
	t.Helper()
	opts = append([]client.WalletOption{client.WithWalletBackoff(time.Millisecond, 2*time.Millisecond)}, opts...)
	w, err := client.NewWallets(url, "lum_wallets_k", opts...)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestWalletsRetriesTransientFailuresWithTheSameBody(t *testing.T) {
	var calls atomic.Int32
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"h1","tenant_id":"u1","amount":5,"status":"held","ttl_seconds":900}`))
	}))
	defer srv.Close()

	h, err := fastWallets(t, srv.URL).Reserve(context.Background(), "u1", 5, "req_1", 0)
	if err != nil || h.ID != "h1" || calls.Load() != 3 {
		t.Fatalf("hold=%+v err=%v calls=%d", h, err, calls.Load())
	}
	if bodies[0] != bodies[2] {
		t.Fatalf("retry changed the body: %q vs %q", bodies[0], bodies[2])
	}
}

func TestWalletsGivesUpAndFailsClosed(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()
	_, err := fastWallets(t, srv.URL, client.WithWalletMaxAttempts(2)).Balance(context.Background(), "u1")
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusBadGateway || calls.Load() != 2 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}

	// An unreachable service is an error too, bounded by the context.
	srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := fastWallets(t, srv.URL).Reserve(ctx, "u1", 1, "k", 0); err == nil {
		t.Fatal("unreachable service: want an error")
	}
}

func TestWalletsDoesNotRetryFinalAnswers(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusPaymentRequired)
		_, _ = w.Write([]byte(`{"error":"insufficient_credits","balance":3,"needed":5}`))
	}))
	defer srv.Close()
	_, err := fastWallets(t, srv.URL).Reserve(context.Background(), "u1", 5, "k", 0)
	var short *client.InsufficientCreditsError
	if !errors.Is(err, client.ErrInsufficientCredits) || !errors.As(err, &short) || short.Balance != 3 || short.Needed != 5 || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestNewWalletsValidates(t *testing.T) {
	for _, tc := range []struct{ url, key string }{{"ftp://x", "k"}, {"http://x", ""}, {"::", "k"}} {
		if _, err := client.NewWallets(tc.url, tc.key); err == nil {
			t.Fatalf("%q %q: want an error", tc.url, tc.key)
		}
	}
}
