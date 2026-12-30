// Package selfhost issues single-use fusionnet admission tickets for one
// preconfigured principal. The embedding service owns its TLS listener,
// destination policy, accounting and credential rotation.
package selfhost

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
)

const (
	TicketPath  = "/v1/ticket"
	tokenPrefix = "ace1_"
	ticketLen   = 43
)

var (
	ErrConfig      = errors.New("selfhost: invalid configuration")
	ErrDenied      = errors.New("selfhost: admission denied")
	ErrLimit       = errors.New("selfhost: capacity reached")
	ErrUnavailable = errors.New("selfhost: ticket service unavailable")
)

func randomTicket() string {
	var b [32]byte
	rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

// GenerateToken creates a new secret for out-of-band provisioning. Its
// prefix keeps the credential outside the native admission ticket format.
func GenerateToken() string { return tokenPrefix + randomTicket() }

func validTicket(s string) bool {
	if len(s) != ticketLen {
		return false
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(s)
	return err == nil && len(b) == 32
}

func validToken(s string) bool {
	t, ok := strings.CutPrefix(s, tokenPrefix)
	return ok && validTicket(t)
}

// Config requires explicit limits. Exit must implement the host's quota
// and destination rules, including per-datagram checks, across all leases.
type Config struct {
	Token                 string
	TicketTTL, LeaseTTL   time.Duration
	MaxPending, MaxActive int
	Exit                  fusionnet.Exit
}

// Keep the bearer credential out of ordinary and Go-syntax debug output.
func (Config) String() string     { return "selfhost.Config{redacted}" }
func (c Config) GoString() string { return c.String() }

// Provider is shared by the HTTPS handler and all acceptors for one node.
// Its in-memory state is local to this process.
type Provider struct {
	ctx                   context.Context
	cancel                context.CancelFunc
	tokenHash             [32]byte
	ticketTTL, leaseTTL   time.Duration
	maxPending, maxActive int
	exit                  fusionnet.Exit

	mu      sync.Mutex
	pending map[[32]byte]time.Time
	active  int
}

func NewProvider(ctx context.Context, c Config) (*Provider, error) {
	if ctx == nil || !validToken(c.Token) || c.TicketTTL <= 0 || c.TicketTTL > time.Minute ||
		c.LeaseTTL <= 0 || c.LeaseTTL > 24*time.Hour || c.MaxPending < 1 || c.MaxPending > 1024 ||
		c.MaxActive < 1 || c.MaxActive > 1024 || c.Exit.Pay == nil || c.Exit.TCP == nil || c.Exit.UDP == nil {
		return nil, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(ctx)
	return &Provider{
		ctx: life, cancel: cancel, tokenHash: sha256.Sum256([]byte(c.Token)),
		ticketTTL: c.TicketTTL, leaseTTL: c.LeaseTTL, maxPending: c.MaxPending, maxActive: c.MaxActive,
		exit: c.Exit, pending: make(map[[32]byte]time.Time),
	}, nil
}

// Revoke permanently denies this credential, invalidates unclaimed tickets
// and cancels every active lease for this provider. Safe to call twice.
func (p *Provider) Revoke() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cancel()
	clear(p.pending)
}

func (p *Provider) issue(ctx context.Context, token string) (string, error) {
	hash := sha256.Sum256([]byte(token))
	if subtle.ConstantTimeCompare(hash[:], p.tokenHash[:]) != 1 {
		return "", ErrDenied
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if ctx.Err() != nil || p.ctx.Err() != nil {
		return "", ErrDenied
	}
	now := time.Now()
	for id, deadline := range p.pending {
		if !now.Before(deadline) {
			delete(p.pending, id)
		}
	}
	if len(p.pending) >= p.maxPending || p.active >= p.maxActive {
		return "", ErrLimit
	}
	ticket := randomTicket()
	p.pending[sha256.Sum256([]byte(ticket))] = now.Add(p.ticketTTL)
	return ticket, nil
}

// ServeHTTP accepts an empty HTTPS POST. Direct TLS is mandatory.
func (p *Provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	auth := r.Header.Values("Authorization")
	if r.TLS == nil || !r.TLS.HandshakeComplete || r.TLS.Version < tls.VersionTLS13 ||
		r.Method != http.MethodPost || r.URL.RequestURI() != TicketPath ||
		r.ContentLength != 0 || len(r.TransferEncoding) != 0 || len(auth) != 1 ||
		!strings.HasPrefix(auth[0], "Bearer ") {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	ticket, err := p.issue(r.Context(), strings.TrimPrefix(auth[0], "Bearer "))
	switch err {
	case nil:
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(ticket))
	case ErrLimit:
		w.WriteHeader(http.StatusTooManyRequests)
	default:
		w.WriteHeader(http.StatusForbidden)
	}
}

// Authorize implements fusionnet.Authorize. The first claim consumes the
// ticket even if a concurrent claim has filled the active lease limit.
func (p *Provider) Authorize(ticket string) (context.Context, fusionnet.Exit, func(), error) {
	if !validTicket(ticket) {
		return nil, fusionnet.Exit{}, nil, ErrDenied
	}
	id := sha256.Sum256([]byte(ticket))
	p.mu.Lock()
	defer p.mu.Unlock()
	deadline, ok := p.pending[id]
	delete(p.pending, id)
	if !ok || p.ctx.Err() != nil || !time.Now().Before(deadline) {
		return nil, fusionnet.Exit{}, nil, ErrDenied
	}
	if p.active >= p.maxActive {
		return nil, fusionnet.Exit{}, nil, ErrLimit
	}
	p.active++
	lease, cancel := context.WithTimeout(p.ctx, p.leaseTTL)
	release := sync.OnceFunc(func() {
		cancel()
		p.mu.Lock()
		p.active--
		p.mu.Unlock()
	})
	context.AfterFunc(lease, release)
	return lease, p.exit, release, nil
}
