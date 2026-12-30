package fusionnet

import (
	"context"
	"io"
	"net"
	"net/netip"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// Extended operations are opt-in on an existing authenticated mux. They do
// not change the IPv4-only operations 1 and 2 or the session handshake.
//
//	TCP: 03 destination
//	UDP: 04 00 00 00 00 00 00, followed by destination size:u16 payload
//
// A destination is type:u8 length:u8 host:length port:u16. Type 1 carries
// four IPv4 octets, 3 a canonical DNS host name, and 4 sixteen IPv6 octets.
// All multi-byte integers use network order. Replies carry numeric sources.
const (
	codecTCPExtended byte = 3
	codecUDPExtended byte = 4
	hostIPv4         byte = 1
	hostName         byte = 3
	hostIPv6         byte = 4
	maxHostLength         = 253
	maxDestination        = 2 + maxHostLength + 2
	maxPinnedHosts        = 64
)

// DestinationResolver is supplied by the service. LookupNetIP must honor
// context cancellation and preserve the absolute name (including its dot).
// A *net.Resolver implements this interface. No default is chosen here.
type DestinationResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// DestinationPolicy enables operations 3 and 4 on an Exit. A nil policy
// refuses both. An empty policy permits only public IPv4. IPv6 and DNS are
// separate opt-ins. Keep the policy immutable for the session lifetime.
// The exit remains responsible for any site-specific egress restrictions.
type DestinationPolicy struct {
	IPv6     bool
	Resolver DestinationResolver
}

var (
	globalV6   = netip.MustParsePrefix("2000::/3")
	excludedV6 = [...]netip.Prefix{
		netip.MustParsePrefix("2001::/23"),     // IETF assignments, including Teredo
		netip.MustParsePrefix("2001:db8::/32"), // documentation
		netip.MustParsePrefix("2002::/16"),     // 6to4
		netip.MustParsePrefix("3fff::/20"),     // documentation
	}
)

func publicDestination(addr netip.AddrPort, ipv6 bool) bool {
	ip := addr.Addr()
	if ip.Is4() {
		return allowed(addr)
	}
	// The global allocation also excludes IPv4-mapped, NAT64, local,
	// multicast, link-local, discard and unspecified addresses.
	if !ipv6 || addr.Port() == 0 || ip.Zone() != "" || !globalV6.Contains(ip) {
		return false
	}
	for _, prefix := range excludedV6 {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

type destination struct {
	ip   netip.Addr
	name string
	port uint16
}

func numericDestination(a netip.AddrPort) destination {
	return destination{ip: a.Addr(), port: a.Port()}
}

// Accept DNS host names in ASCII wire form. Convert internationalized
// names to IDNA A-labels before calling this API. No search-list names,
// numeric final labels, URL syntax, ambiguous IP literals or local suffixes.
func canonicalHost(host string) (string, bool) {
	host = strings.TrimSuffix(host, ".")
	if len(host) < 3 || len(host) > maxHostLength || !strings.Contains(host, ".") {
		return "", false
	}
	start := 0
	for i := 0; i <= len(host); i++ {
		if i == len(host) || host[i] == '.' {
			if i-start < 1 || i-start > 63 || host[start] == '-' || host[i-1] == '-' {
				return "", false
			}
			if i == len(host) {
				break
			}
			start = i + 1
			continue
		}
		c := host[i]
		if c != '-' && !(c >= '0' && c <= '9') && !(c >= 'A' && c <= 'Z') && !(c >= 'a' && c <= 'z') {
			return "", false
		}
	}
	host = strings.ToLower(host)
	tld := host[start:]
	if tld[0] < 'a' || tld[0] > 'z' {
		return "", false
	}
	switch tld {
	case "localhost", "local", "localdomain", "internal", "home", "lan", "corp",
		"arpa", "onion", "invalid", "test", "example", "alt":
		return "", false
	}
	return host, true
}

func parseDestination(addr string) (destination, error) {
	if a, err := netip.ParseAddrPort(addr); err == nil {
		if publicDestination(a, true) {
			return numericDestination(a), nil
		}
		return destination{}, errFlow
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || len(port) < 1 || len(port) > 5 || len(addr) != len(host)+1+len(port) {
		return destination{}, errFlow
	}
	n, err := strconv.ParseUint(port, 10, 16)
	name, ok := canonicalHost(host)
	if err != nil || n == 0 || !ok {
		return destination{}, errFlow
	}
	return destination{name: name, port: uint16(n)}, nil
}

// encode requires a checked destination and room for maxDestination bytes.
func (d destination) encode(b []byte) int {
	var n int
	if d.name != "" {
		b[0] = hostName
		n = copy(b[2:], d.name)
	} else {
		b[0] = hostIPv4
		if d.ip.Is6() {
			b[0] = hostIPv6
		}
		n = copy(b[2:], d.ip.AsSlice())
	}
	b[1] = byte(n)
	be.PutUint16(b[2+n:], d.port)
	return 4 + n
}

// Once a frame has begun, incomplete fields are fatal: a later read must
// never reinterpret a partially consumed frame as the next destination.
func readDestination(r io.Reader) (destination, error) {
	var b [maxHostLength + 2]byte
	if n, err := io.ReadFull(r, b[:2]); err != nil {
		if n == 0 {
			return destination{}, err
		}
		return destination{}, errFlow
	}
	kind, size := b[0], int(b[1])
	switch {
	case kind == hostIPv4 && size == 4:
	case kind == hostIPv6 && size == 16:
	case kind == hostName && size >= 3 && size <= maxHostLength:
	default:
		return destination{}, errFlow
	}
	if _, err := io.ReadFull(r, b[:size+2]); err != nil {
		return destination{}, errFlow
	}
	d := destination{port: be.Uint16(b[size:])}
	if d.port == 0 {
		return destination{}, errFlow
	}
	if kind == hostName {
		raw := string(b[:size])
		name, ok := canonicalHost(raw)
		if !ok || name != raw {
			return destination{}, errFlow
		}
		d.name = name
	} else {
		d.ip, _ = netip.AddrFromSlice(b[:size])
		if !publicDestination(netip.AddrPortFrom(d.ip, d.port), true) {
			return destination{}, errFlow
		}
	}
	return d, nil
}

// A typed nil *net.Resolver must not implicitly select the system resolver.
func configuredResolver(r DestinationResolver) bool {
	if r == nil {
		return false
	}
	v := reflect.ValueOf(r)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return !v.IsNil()
	}
	return true
}

// resolve is used only on the server. Check the entire answer before
// selecting its first address, then pass only the numeric target to Exit.
// UDP pins each name for the association and fails closed at the bound.
func (p DestinationPolicy) resolve(ctx context.Context, d destination, pins map[string]netip.Addr) (netip.AddrPort, error) {
	if ctx.Err() != nil || d.port == 0 {
		return netip.AddrPort{}, errFlow
	}
	ip := d.ip
	if d.name != "" {
		if !configuredResolver(p.Resolver) {
			return netip.AddrPort{}, errFlow
		}
		var found bool
		if ip, found = pins[d.name]; !found {
			if len(pins) >= maxPinnedHosts {
				return netip.AddrPort{}, errFlow
			}
			network := "ip4"
			if p.IPv6 {
				network = "ip"
			}
			query, stop := context.WithTimeout(ctx, openTimeout)
			answers, err := p.Resolver.LookupNetIP(query, network, d.name+".")
			ok := err == nil && query.Err() == nil && len(answers) > 0
			stop()
			if !ok {
				return netip.AddrPort{}, errFlow
			}
			for _, answer := range answers {
				// net.Resolver may represent an A record as IPv4-mapped.
				if answer.Zone() != "" || !publicDestination(netip.AddrPortFrom(answer.Unmap(), d.port), p.IPv6) {
					return netip.AddrPort{}, errFlow
				}
			}
			ip = answers[0].Unmap()
			if pins != nil {
				pins[d.name] = ip
			}
		}
	}
	a := netip.AddrPortFrom(ip, d.port)
	if ctx.Err() != nil || !publicDestination(a, p.IPv6) {
		return netip.AddrPort{}, errFlow
	}
	return a, nil
}

// TCPExtended requests operation 3 without any local resolution or retry
// through another codec. Unsupported peers refuse the stream.
func (c *Client) TCPExtended(addr string) (net.Conn, error) {
	d, err := parseDestination(addr)
	if err != nil {
		return nil, err
	}
	var head [1 + maxDestination]byte
	head[0] = codecTCPExtended
	n := d.encode(head[1:])
	return c.open(head[:1+n])
}

// PacketsExtended requests operation 4. Send accepts host:port and numeric
// destinations. Receive always returns a validated numeric source. A bad
// destination or failed resolution on the server closes this association.
func (c *Client) PacketsExtended() (*Packets, error) {
	s, err := c.open([]byte{codecUDPExtended, 0, 0, 0, 0, 0, 0})
	if err != nil {
		return nil, err
	}
	return &Packets{c: s, extended: true}, nil
}

func (u *Packets) LocalAddr() net.Addr                { return u.c.LocalAddr() }
func (u *Packets) SetDeadline(t time.Time) error      { return u.c.SetDeadline(t) }
func (u *Packets) SetReadDeadline(t time.Time) error  { return u.c.SetReadDeadline(t) }
func (u *Packets) SetWriteDeadline(t time.Time) error { return u.c.SetWriteDeadline(t) }
