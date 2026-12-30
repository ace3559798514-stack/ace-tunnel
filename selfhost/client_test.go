package selfhost

import (
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func clientFor(t *testing.T, h http.Handler, token string) *Client {
	t.Helper()
	s := httptest.NewTLSServer(h)
	t.Cleanup(s.Close)
	roots := x509.NewCertPool()
	roots.AddCert(s.Certificate())
	c, err := NewClient(s.URL+TicketPath, token, roots)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestClientConfiguration(t *testing.T) {
	cfg := testConfig()
	for _, endpoint := range []string{
		"http://example.invalid/v1/ticket",
		"https://example.invalid:0/v1/ticket",
		"https://example.invalid:65536/v1/ticket",
		"https://example.invalid/v1/ticket?x=1",
		"https://example.invalid/v1/ticket#frag",
		"https://example.invalid/v1/%74icket",
		"https://user@example.invalid/v1/ticket",
		"https:///v1/ticket",
	} {
		if _, err := NewClient(endpoint, cfg.Token, nil); err != ErrConfig {
			t.Fatal("accepted invalid endpoint")
		}
	}
	client, err := NewClient("https://example.invalid:443/v1/ticket", cfg.Token, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range []any{cfg, &cfg, client, *client} {
		if strings.Contains(fmt.Sprintf("%v %+v %#v", obj, obj, obj), cfg.Token) {
			t.Fatal("credential leaked into debug output")
		}
	}
}

func TestClientTrustAndRedirects(t *testing.T) {
	token := GenerateToken()
	var hits atomic.Int32
	c := clientFor(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == TicketPath {
			http.Redirect(w, r, "/moved", http.StatusTemporaryRedirect)
			return
		}
		_, _ = io.WriteString(w, randomTicket())
	}), token)
	untrusted, err := NewClient(c.endpoint, token, x509.NewCertPool())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := untrusted.Ticket(t.Context()); err != ErrUnavailable || hits.Load() != 0 {
		t.Fatal("untrusted server received a request")
	}
	if _, err := c.Ticket(t.Context()); err != ErrUnavailable || hits.Load() != 1 {
		t.Fatal("redirect followed")
	}
}

func TestClientRejectsInvalidResponse(t *testing.T) {
	token := GenerateToken()
	for _, body := range []string{"", token, randomTicket() + "\n", randomTicket()[:42] + "!", randomTicket()[:42] + "B"} {
		c := clientFor(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, body)
		}), token)
		if got, err := c.Ticket(t.Context()); got != "" || err != ErrUnavailable {
			t.Fatal("invalid response accepted or leaked")
		}
	}
}

func TestClientCancellation(t *testing.T) {
	started := make(chan struct{})
	c := clientFor(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
			t.Error("request still active after cancellation")
		}
	}), GenerateToken())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.Ticket(ctx)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("loopback did not start")
	}
	cancel()
	if <-done != context.Canceled {
		t.Fatal("in-flight cancellation lost")
	}
	if _, err := c.Ticket(ctx); err != context.Canceled {
		t.Fatal("pre-canceled context ignored")
	}
}
