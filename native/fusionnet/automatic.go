package fusionnet

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/netip"
	"sort"
	"sync"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
)

// An offer is supplied by the trusted node adapter, never by the probe.
// The adapter checks node pinning and obtains exactly one device ticket.
// Openers must bind the original physical network before the first packet.
type Candidate struct {
	Address  netip.AddrPort
	Network  string
	OpenTCP  OpenTCP
	OpenUDP  OpenSocket
	site     bool
	backup   *Candidate
	endpoint *EndpointConfig
}

// Keep the upgrade status out of errors exposed to users. Never log the
// request path, response body, credentials or any nested URL errors.
type websiteFailure struct {
	status int
	err    error
}

func (e *websiteFailure) Error() string { return "website upgrade failed" }
func (e *websiteFailure) Unwrap() error { return e.err }

func validNodeIP(ip netip.Addr) bool {
	return ip.IsValid() && !ip.Is4In6() && ip.Zone() == "" && (ip.IsGlobalUnicast() || ip.IsLoopback())
}

func (a Candidate) validFor(endpoint *EndpointConfig) bool {
	ip := a.Address.Addr()
	if !validNodeIP(ip) {
		return false
	}
	cfg := endpoint.settings()
	if a.site {
		if a.endpoint != endpoint || cfg.WebsiteHost == "" || a.Network != "tcp4" ||
			int(a.Address.Port()) != cfg.WebsitePort || !allowed(a.Address) || a.OpenTCP == nil || a.OpenUDP != nil {
			return false
		}
		return a.backup == nil || a.backup.site && a.backup.backup == nil &&
			a.backup.Address != a.Address && a.backup.validFor(endpoint)
	}
	if int(a.Address.Port()) != cfg.FirstPort || a.backup != nil {
		return false
	}
	switch a.Network {
	case "tcp4", "tcp6":
		return a.OpenTCP != nil && a.OpenUDP == nil && ip.Is4() == (a.Network == "tcp4")
	case "udp4", "udp6":
		return a.OpenUDP != nil && a.OpenTCP == nil && ip.Is4() == (a.Network == "udp4")
	}
	return false
}

type Choice struct {
	Network   string
	Address   netip.AddrPort
	Paths     int
	Attempted int
	Setup     time.Duration
	RoundTrip time.Duration
	// Entries are fixed by priority. Only a fully joined group exposes a
	// Network, Address or Paths. No socket error text, key or ID is retained.
	Failures [4]string
}

// Use one Selector per local network and node. The zero value retains the
// original example endpoint. Reset clears hints and keeps the endpoint.
type Selector struct {
	endpoint *EndpointConfig
	mu       sync.Mutex
	epoch    uint64
	hint     Choice
	until    time.Time
	demand   int
	pending  context.CancelFunc
}

func (s *Selector) Reset() {
	s.mu.Lock()
	cancel := s.pending
	s.pending = nil
	s.epoch++
	s.hint = Choice{}
	s.until = time.Time{}
	s.demand = 0
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
func (s *Selector) start(cancel context.CancelFunc) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil {
		return 0, false
	}
	s.pending = cancel
	return s.epoch, true
}
func (s *Selector) finish(epoch uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if epoch == s.epoch {
		s.pending = nil
	}
}
func (s *Selector) preferred(now time.Time) (Choice, int, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !now.Before(s.until) {
		return Choice{}, 0, s.epoch
	}
	return s.hint, s.demand, s.epoch
}
func (s *Selector) remember(c Choice, epoch uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if epoch != s.epoch {
		return false
	}
	s.hint = c
	s.until = time.Now().Add(5 * time.Minute)
	s.demand = 0
	return true
}
func (s *Selector) activity(c Choice, epoch uint64, peak int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.epoch == epoch && s.hint == c {
		s.demand = max(s.demand, min(peak, maxFlows))
	}
}

type attempt struct {
	slot       int
	offer      Candidate
	conn       net.Conn
	rtt, setup time.Duration
	err        error
	phase      string
	feedback   interface{ returnLoss() int }
}

func (a *attempt) close() {
	if a.conn == nil {
		return
	}
	if c, ok := a.conn.(*tls.Conn); ok {
		_ = c.NetConn().Close()
	} else {
		_ = a.conn.Close()
	}
	a.conn = nil
}
func (a attempt) budget(demand int) int {
	// A usable high-latency website is often bandwidth-delay limited. The
	// public front door and inner TLS incur separate round trips. Compare
	// spare lanes to the first site's measured RTT, not a UDP handshake.
	if a.offer.site {
		if demand < 2 || a.rtt > time.Second || a.setup > 6*time.Second {
			return 1
		}
		if demand >= 5 {
			return 3
		}
		return 2
	}
	// A single lost DTLS flight can make setup slow even when both probe
	// sizes return promptly. The spare still needs its own verified echo.
	recovered := a.offer.OpenUDP != nil && demand >= 2 && a.rtt > 0 && a.rtt <= 155*time.Millisecond && a.setup <= 1400*time.Millisecond
	if a.rtt > 230*time.Millisecond || a.setup > 900*time.Millisecond && !recovered {
		return 1
	}
	if demand >= 5 && a.rtt < 155*time.Millisecond {
		return 3
	}
	if demand >= 2 || demand == 0 && a.offer.OpenUDP != nil && a.rtt < 145*time.Millisecond {
		return 2
	}
	return 1
}

func (a attempt) spareTimeout() time.Duration {
	normal := min(700*time.Millisecond, max(220*time.Millisecond, 2*a.setup))
	if a.offer.OpenUDP == nil {
		return normal
	}
	// Leave room for one 200ms DTLS retransmit and the follow-up response.
	// The overall setup deadline is unchanged.
	return max(normal, min(1050*time.Millisecond, a.setup+2*a.rtt+670*time.Millisecond))
}

// The client supplies random challenges before selecting a transport. This
// step never sends the single-use credential. Losing paths cannot consume
// the lease or open an application stream.
func tryPath(ctx context.Context, o Candidate, idx int, roots *x509.CertPool) attempt {
	a := attempt{offer: o, phase: "open", slot: idx}
	ep := o.endpoint.settings()
	if o.endpoint == nil {
		ep.RootCAs = roots
	}
	start := time.Now()
	if o.site {
		a.phase = "websocket"
	}
	if o.OpenTCP != nil {
		open := func(ctx context.Context, family string, ep netip.AddrPort) (net.Conn, error) {
			conn, err := o.OpenTCP(ctx, family, ep)
			if err == nil && conn != nil {
				a.phase = "tls"
			}
			return conn, err
		}
		c, e := handshakeTCP(ctx, open, o.Address, ep)
		if e != nil {
			a.err = e
			return a
		}
		a.conn = c
	} else {
		open := func(dst *net.UDPAddr) (net.PacketConn, error) {
			conn, err := o.OpenUDP(dst)
			if err == nil && conn != nil {
				a.phase = "dtls"
				a.feedback, _ = conn.(interface{ returnLoss() int })
			}
			return conn, err
		}
		c, e := handshakePath(ctx, open, o.Address.Addr(), ep, idx)
		if e != nil {
			a.err = e
			return a
		}
		a.conn = c
	}
	a.phase = "probe"
	a.rtt, a.err = roundTrip(ctx, a.conn, o.OpenTCP != nil)
	a.setup = time.Since(start)
	if a.err == nil {
		a.err = ctx.Err()
	}
	if a.err != nil {
		a.close()
	}
	return a
}

var ErrNoPath = errors.New("no verified ACE route")

// Priority is a client invariant. Neither server ordering nor a previous
// winner may promote TCP ahead of an available and functioning UDP path.
func priority(name string) int {
	switch name {
	case "udp4":
		return 0
	case "udp6":
		return 1
	case "tcp4":
		return 2
	case "tcp6":
		return 3
	}
	return 4
}

// The website has an extra authenticated hop and an inner TLS handshake.
// A previously fast alternative must never shrink that work to a single RTT.
func offerTimeout(o Candidate, count int, hint Choice) time.Duration {
	if o.site {
		return 6500 * time.Millisecond
	}
	if count == 1 {
		return 4500 * time.Millisecond
	}
	wait := 1700 * time.Millisecond
	if o.OpenTCP != nil {
		wait = 2350 * time.Millisecond
	}
	if hint.Network != "" && priority(o.Network) < priority(hint.Network) {
		wait = min(wait, max(800*time.Millisecond, 3*hint.Setup))
	}
	return wait
}

// Only the current website can have concurrent probes. Give the primary
// a small head start so an immediate failure opens no other socket. Every
// worker performs the same full TLS and challenge checks, without a ticket.
func probeOffer(ctx context.Context, o Candidate, demand int, roots *x509.CertPool) (attempt, []attempt) {
	if !o.site || demand < 2 {
		return tryPath(ctx, o, 0, roots), nil
	}
	extra := (attempt{offer: o}).budget(demand) - 1
	trial, stop := context.WithCancel(ctx)
	defer stop()
	start := make(chan struct{})
	launch := sync.OnceFunc(func() { close(start) })
	headStart := time.AfterFunc(75*time.Millisecond, launch)
	defer headStart.Stop()
	results := make(chan attempt, extra)
	for i := range extra {
		go func() {
			select {
			case <-trial.Done():
			case <-start:
			}
			if e := trial.Err(); e != nil {
				results <- attempt{err: e}
				return
			}
			probe := tryPath(trial, o, i+1, roots)
			if websiteRefusal(probe.err) {
				stop()
			}
			results <- probe
		}()
	}
	first := tryPath(trial, o, 0, roots)
	// Spares have already had most of the primary's setup time. Allow
	// bounded jitter, leaving room for the mandatory group confirmation.
	wait := min(650*time.Millisecond, max(180*time.Millisecond, first.rtt+100*time.Millisecond))
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline)-max(300*time.Millisecond, 2*first.rtt))
	}
	keep := first.err == nil && first.budget(demand) > 1
	if !keep || wait <= 0 {
		stop()
	} else {
		launch()
		tail := time.AfterFunc(wait, stop)
		defer tail.Stop()
	}
	// Drain even after cancellation. A late identity failure disqualifies
	// all paths, including a nominally successful primary. Never promote
	// a spare over a failed primary or let a worker outlive this selection.
	var spares []attempt
	for range extra {
		probe := <-results
		if trustFailure(probe.err) {
			first.err = errPeer
		} else if websiteRefusal(probe.err) && !websiteRefusal(first.err) {
			first.err = probe.err
		}
		if !keep || probe.err != nil || probe.rtt > max(2*first.rtt, first.rtt+250*time.Millisecond) {
			probe.close()
		} else {
			spares = append(spares, probe)
		}
	}
	if first.err != nil {
		first.close()
		for i := range spares {
			spares[i].close()
		}
		return first, nil
	}
	return first, spares
}

// A website edge is only a transport. Its primary must pass both TLS
// handshakes and the inner echo before a ticket may be sent.
type websiteResult struct {
	first  attempt
	spares []attempt
}

func (r *websiteResult) close() {
	r.first.close()
	for i := range r.spares {
		r.spares[i].close()
	}
}

func websiteRefusal(e error) bool {
	var status *websiteFailure
	return trustFailure(e) || errors.As(e, &status) && status.status > 0 && status.status < 500
}

// Don't divide a slow connection's 6.5s budget into 3.9s / 2.6s deadlines.
// Start one verified alternative if the first edge is still waiting. Neither
// probe has a credential. Only the winning edge can supply a group.
// Both probes must exit before the caller proceeds to admission.
func probeAvailable(ctx context.Context, o Candidate, demand int, roots *x509.CertPool) (attempt, []attempt) {
	if o.OpenUDP != nil && adaptivePaths {
		return probeDatagramGroup(ctx, o, demand, roots)
	}
	if !o.site || o.backup == nil {
		return probeOffer(ctx, o, demand, roots)
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) < 3*time.Second {
		return probeOffer(ctx, o, demand, roots)
	}
	trial, stop := context.WithCancel(ctx)
	defer stop()
	results := make(chan websiteResult, 2)
	run := func(edge Candidate, n int) {
		first, spares := probeOffer(trial, edge, n, roots)
		results <- websiteResult{first, spares}
	}
	// Two lanes at the preferred edge plus one possible alternative. A
	// prompt retriable failure gives the second edge the full lane budget.
	go run(o, min(demand, 2))
	timer := time.NewTimer(1200 * time.Millisecond)
	defer timer.Stop()
	select {
	case r := <-results:
		if r.first.err == nil || ctx.Err() != nil || websiteRefusal(r.first.err) {
			return r.first, r.spares
		}
		return probeOffer(ctx, *o.backup, demand, roots)
	case <-ctx.Done():
		r := <-results
		r.close()
		if !websiteRefusal(r.first.err) {
			r.first.err = ctx.Err()
		}
		return r.first, nil
	case <-timer.C:
	}
	go run(*o.backup, 1)
	a := <-results
	if a.first.err == nil || websiteRefusal(a.first.err) {
		stop()
	}
	b := <-results
	// Even a late identity failure or explicit HTTP refusal invalidates
	// a concurrent success. A transport timeout alone does not.
	if trustFailure(b.first.err) || !websiteRefusal(a.first.err) &&
		(websiteRefusal(b.first.err) || a.first.err != nil && b.first.err == nil) {
		a, b = b, a
	}
	b.close()
	if ctx.Err() != nil && !websiteRefusal(a.first.err) {
		a.close()
		a.first.err = ctx.Err()
	}
	if a.first.err != nil {
		a.close()
		return a.first, nil
	}
	return a.first, a.spares
}

func selectOffer(ctx context.Context, offers []Candidate, hint Choice, demand int, roots *x509.CertPool, failures *[4]string) ([]attempt, int, error) {
	sort.Slice(offers, func(i, j int) bool { return priority(offers[i].Network) < priority(offers[j].Network) })
	var reserve []attempt
	var until time.Time
	reserveLoss := 101
	tried := 0
	defer func() { closeAttempts(reserve) }()
	for i, o := range offers {
		if ctx.Err() != nil {
			return nil, i, ctx.Err()
		}
		wait := offerTimeout(o, len(offers), hint)
		if len(reserve) > 0 {
			wait = min(wait, time.Until(until))
			if wait <= 0 {
				break
			}
		}
		start := time.Now()
		tried++
		trial, end := context.WithTimeout(ctx, wait)
		a, spares := probeAvailable(trial, o, demand, roots)
		end()
		if a.err == nil {
			paths, loss := usableLanes(append([]attempt{a}, spares...))
			if loss < impairedReturn || len(offers) == 1 {
				return paths, tried, nil
			}
			// The HK repair layer can deliver both echoes despite severe loss.
			// Keep this fully probed group, without a ticket, while looking for
			// a usable alternative in the caller's original set. The server
			// starts its admission timeout after DTLS, so bound the wait here.
			if loss < reserveLoss {
				closeAttempts(reserve)
				reserve, reserveLoss = paths, loss
				until = start.Add(setupTimeout - 1500*time.Millisecond)
				if d, ok := ctx.Deadline(); ok && d.Add(-1500*time.Millisecond).Before(until) {
					until = d.Add(-1500 * time.Millisecond)
				}
			} else {
				closeAttempts(paths)
			}
			continue
		}
		failures[priority(o.Network)] = a.phase
		if trustFailure(a.err) {
			failures[priority(o.Network)] = "identity"
			return nil, i + 1, errPeer
		}
		if websiteRefusal(a.err) {
			return nil, tried, a.err
		}
	}
	if ctx.Err() != nil {
		return nil, tried, ctx.Err()
	}
	if len(reserve) > 0 {
		chosen := reserve
		reserve = nil
		return chosen, tried, nil
	}
	return nil, tried, ErrNoPath
}

func (s *Selector) Dial(ctx context.Context, offers []Candidate, mode, ticket string, demand int) (*Client, Choice, error) {
	return s.dial(ctx, offers, mode, ticket, demand, nil)
}

// PrepareDial validates and snapshots the offers before an issuer is contacted.
// Each invocation starts with a fresh selector, independent of any other
// session or interface hints. Socket openers must be safe for concurrent use
// and enforce the host's current route policy. No credentials are captured.
func (s *Selector) PrepareDial(offers []Candidate, mode string, demand int) (func(context.Context, string) (*Client, Choice, error), error) {
	if s == nil || s.endpoint == nil {
		return nil, errPolicy
	}
	available, err := s.availableOffers(offers, mode, demand)
	if err != nil {
		return nil, err
	}
	ep := s.endpoint
	return func(ctx context.Context, ticket string) (*Client, Choice, error) {
		fresh := &Selector{endpoint: ep}
		return fresh.Dial(ctx, available, mode, ticket, demand)
	}, nil
}

func (s *Selector) availableOffers(offers []Candidate, mode string, demand int) ([]Candidate, error) {
	if !adaptivePaths || s == nil || len(offers) < 1 || len(offers) > 4 || demand < 0 || demand > maxFlows {
		return nil, errPolicy
	}
	var available []Candidate
	unique := map[string]bool{}
	for _, o := range offers {
		if !o.validFor(s.endpoint) || unique[o.Network] {
			return nil, errPolicy
		}
		unique[o.Network] = true
		o.endpoint = s.endpoint
		if mode == "auto" || mode == o.Network {
			available = append(available, o)
		}
	}
	if len(available) == 0 {
		return nil, errPolicy
	}
	return available, nil
}

func (s *Selector) dial(ctx context.Context, offers []Candidate, mode, ticket string, demand int, roots *x509.CertPool) (*Client, Choice, error) {
	if ctx == nil || !ticketForm.MatchString(ticket) {
		return nil, Choice{}, errPolicy
	}
	if ctx.Err() != nil {
		return nil, Choice{}, ctx.Err()
	}
	available, err := s.availableOffers(offers, mode, demand)
	if err != nil {
		return nil, Choice{}, err
	}
	limit := setupTimeout
	for _, o := range available {
		if o.site && len(available) > 1 {
			// Budget for UDP4 + UDP6 + website + TCP6 and final admission.
			// The caller's earlier cancellation or lease deadline always wins.
			limit = 16 * time.Second
		}
	}
	setup, stop := context.WithTimeout(ctx, limit)
	defer stop()
	epoch, ok := s.start(stop)
	if !ok {
		return nil, Choice{}, errPolicy
	}
	defer s.finish(epoch)
	hint, last, seen := s.preferred(time.Now())
	if seen != epoch {
		return nil, Choice{}, context.Canceled
	}
	if demand == 0 {
		demand = last
	}
	var failures [4]string
	paths, count, e := selectOffer(setup, available, hint, demand, roots, &failures)
	if e != nil {
		return nil, Choice{Attempted: count, Failures: failures}, e
	}
	first := paths[0]
	chosen := Choice{Network: first.offer.Network, Address: first.offer.Address, Paths: len(paths), Attempted: count, Setup: first.setup, RoundTrip: first.rtt, Failures: failures}
	failed := func(phase string) Choice {
		w := Choice{Attempted: count, Failures: failures}
		w.Failures[priority(first.offer.Network)] = phase
		return w
	}
	defer func() {
		for i := range paths {
			paths[i].close()
		}
	}()
	// UDP probes already reserved their physical slots. Only add direct stream spares here.
	for i := 1; first.offer.OpenTCP != nil && !first.offer.site && i < first.budget(demand); i++ {
		trial, end := context.WithTimeout(setup, first.spareTimeout())
		spare := tryPath(trial, first.offer, i, roots)
		end()
		if trustFailure(spare.err) {
			return nil, failed("identity"), errPeer
		}
		if spare.err != nil || spare.rtt > max(2*first.rtt, first.rtt+40*time.Millisecond) {
			spare.close()
			break
		}
		paths = append(paths, spare)
		chosen.Paths++
	}
	var id [16]byte
	if _, e = rand.Read(id[:]); e != nil {
		return nil, failed("local"), e
	}
	if setup.Err() != nil {
		return nil, failed("cancelled"), setup.Err()
	}
	code := byte(profileTag | (1<<len(paths) - 1))
	var slots [PathCount]int
	if first.offer.OpenUDP != nil {
		// Server sends the accepted subset in physical port order. A missing
		// first port must not renumber surviving handshakes or their callbacks.
		sort.Slice(paths, func(i, j int) bool { return paths[i].slot < paths[j].slot })
		code = profileTag
		for i, path := range paths {
			slots[i] = path.slot
			code |= 1 << path.slot
		}
	}
	join, end := context.WithCancel(setup)
	defer end()
	ready := make(chan error, len(paths))
	for i, p := range paths {
		go func() {
			var err error
			if c, ok := p.conn.(*tls.Conn); ok {
				err = joinTCP(join, c, ticket, id, i, code, s.endpoint.settings().ServerName)
			} else {
				_, err = joinPath(join, p.conn.(*dtls.Conn), ticket, id, slots[i], code)
			}
			ready <- err
		}()
	}
	for range paths {
		if err := <-ready; err != nil && e == nil {
			e = err
			end()
		}
	}
	if e != nil {
		return nil, failed("confirmation"), e
	}
	if setup.Err() != nil {
		return nil, failed("confirmation"), setup.Err()
	}
	var c *Client
	if first.offer.OpenTCP != nil {
		links := make([]*tcpLink, len(paths))
		for i, p := range paths {
			links[i] = bindTCP(ctx, p.conn.(*tls.Conn))
		}
		c, e = newGroupClient(links)
	} else {
		packets := make([]*dtls.Conn, len(paths))
		for i, p := range paths {
			packets[i] = p.conn.(*dtls.Conn)
		}
		h := linkPolicy(fusion.Hooks{ClientUpload: true}, code)
		h.Startup = func(i int, msg []byte) (bool, error) {
			return len(msg) == 2 && msg[0] == 0xac && int(msg[1]) == slots[i], nil
		}
		var links []*fusion.Link
		links, e = groupLinks(ctx, packets, h)
		if e == nil {
			c, e = newGroupClient(links)
		}
	}
	if e != nil {
		return nil, failed("streams"), e
	}
	for i := range paths {
		paths[i].conn = nil
	}
	c.selection = code
	if setup.Err() != nil || !s.remember(chosen, epoch) {
		_ = c.Close()
		return nil, failed("cancelled"), context.Canceled
	}
	c.load.report = func(peak int) { s.activity(chosen, epoch, peak) }
	return c, chosen, nil
}
