package fusionnet

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"
	"testing/iotest"
)

type destinationLookup func(context.Context, string, string) ([]netip.Addr, error)

func (r destinationLookup) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return r(ctx, network, host)
}

func TestDestinationCodec(t *testing.T) {
	longest := strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("z", 61)
	for _, tc := range []struct {
		addr string
		want []byte
	}{
		{"1.1.1.1:53", []byte{1, 4, 1, 1, 1, 1, 0, 53}},
		{"ExAmple.org.:443", append(append([]byte{3, 11}, "example.org"...), 1, 187)},
		{"[2606:4700:4700::1111]:65535", []byte{4, 16, 38, 6, 71, 0, 71, 0, 0, 0, 0, 0, 0, 0, 0, 0, 17, 17, 255, 255}},
		{longest + ":80", append(append([]byte{3, 253}, longest...), 0, 80)},
	} {
		dst, err := parseDestination(tc.addr)
		if err != nil {
			t.Fatal(tc.addr, err)
		}
		var b [maxDestination]byte
		n := dst.encode(b[:])
		if !bytes.Equal(b[:n], tc.want) {
			t.Fatalf("%s encoded as %x", tc.addr, b[:n])
		}
		got, err := readDestination(iotest.OneByteReader(bytes.NewReader(b[:n])))
		if err != nil || got != dst {
			t.Fatal(got, err)
		}
		for i := 0; i < n; i++ {
			if _, err = readDestination(bytes.NewReader(b[:i])); err == nil {
				t.Fatalf("accepted %d/%d bytes", i, n)
			}
		}
	}
}

func TestDestinationRejectsUnsafeTargets(t *testing.T) {
	var blocked = []string{
		"0.1.2.3", "10.0.0.1", "100.100.100.200", "127.0.0.1", "168.63.129.16",
		"169.254.169.254", "172.16.0.1", "192.0.0.1", "192.0.2.1", "192.168.1.1",
		"192.88.99.1", "198.18.0.1", "198.51.100.1", "203.0.113.1", "224.0.0.1", "240.1.1.1",
		"255.255.255.255", "::", "::1", "::10.1.1.1", "::ffff:127.0.0.1",
		"64:ff9b::a9fe:a9fe", "64:ff9b:1::1", "100::1", "2001::1", "2001:2::1",
		"2001:20::1", "2001:db8::1", "2002:7f00:1::1", "3fff:123::1", "5f00::1",
		"fc00::1", "fd00:ec2::254", "fe80::1", "fec0::1", "ff02::1", "2606:4700::1%eth0",
	}
	for _, s := range blocked {
		addr := netip.AddrPortFrom(netip.MustParseAddr(s), 80)
		if _, err := parseDestination(addr.String()); err == nil || publicDestination(addr, true) {
			t.Fatal("accepted restricted IP", s)
		}
		// Do not encode zones: a wire address never includes a scope ID.
		if addr.Addr().Zone() == "" {
			var b [maxDestination]byte
			n := numericDestination(addr).encode(b[:])
			if _, err := readDestination(bytes.NewReader(b[:n])); err == nil {
				t.Fatal("accepted restricted wire IP", s)
			}
		}
		resolver := destinationLookup(func(context.Context, string, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1"), addr.Addr()}, nil
		})
		p := DestinationPolicy{IPv6: true, Resolver: resolver}
		if _, err := p.resolve(t.Context(), destination{name: "example.org", port: 80}, nil); err == nil {
			t.Fatal("accepted mixed answer", s)
		}
	}
	for _, s := range []string{
		"127.0.0.1.:80", "127.1:80", "2130706433:80", "0177.0.0.1:80", "0x7f.0x1:80",
		"[::ffff:1.1.1.1]:53", "[example.org]:443", "example.org:0", "example.org:65536",
		"example.org:-1", "example.org:+1", "example.org:foo", "example.org:", ":80", "localhost:80",
		"local:80", "x.local:80", "x.localhost:80", "metadata.google.internal:80", "x.home.arpa:80",
		"example.org..:80", ".example.org:80", "a..org:80", "a.-b.org:80", "a-.org:80",
		"a_1.org:80", "x%20.org:80", "a\x00.org:80", "a\n.org:80", "a.例:80", "a.org/path:80",
		"host@x.org:80", "https://example.org:443", strings.Repeat("a", 64) + ".org:80",
		strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("z", 62) + ":80",
	} {
		if _, err := parseDestination(s); err == nil {
			t.Fatal("accepted malformed or local target", s)
		}
	}
	for _, bad := range [][]byte{
		{0, 4, 1, 1, 1, 1, 0, 53}, {1, 3, 1, 1, 1, 0, 53}, {4, 4, 1, 1, 1, 1, 0, 53},
		{3, 0, 0, 1}, {3, 254}, {3, 255}, {1, 4, 1, 1, 1, 1, 0, 0},
		{3, 3, 'a', '.', '1', 0, 80}, {3, 3, 'A', '.', 'b', 0, 80},
		{3, 4, 'a', '.', 'b', '.', 0, 80}, {3, 3, 'a', 0, 'b', 0, 80},
	} {
		if _, err := readDestination(bytes.NewReader(bad)); err == nil {
			t.Fatalf("accepted malformed destination %x", bad)
		}
	}
}

func TestDestinationResolverPolicy(t *testing.T) {
	v4 := netip.MustParseAddr("1.1.1.1")
	v6 := netip.MustParseAddr("2606:4700:4700::1111")
	mapped := netip.MustParseAddr("::ffff:1.1.1.1")
	dst := destination{name: "example.org", port: 443}
	for _, tc := range []struct {
		name    string
		ipv6    bool
		answers []netip.Addr
		err     error
		cancel  bool
		want    netip.Addr
	}{
		{"v4", false, []netip.Addr{mapped}, nil, false, v4},
		{"v6", true, []netip.Addr{v6, v4}, nil, false, v6},
		{"disabled family", false, []netip.Addr{v6}, nil, false, netip.Addr{}},
		{"invalid answer", true, []netip.Addr{{}}, nil, false, netip.Addr{}},
		{"empty", true, nil, nil, false, netip.Addr{}},
		{"partial error", true, []netip.Addr{v4}, errors.New("lookup failed"), false, netip.Addr{}},
		{"revoked", true, []netip.Addr{v4}, nil, true, netip.Addr{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			calls := 0
			p := DestinationPolicy{IPv6: tc.ipv6, Resolver: destinationLookup(func(q context.Context, netw, name string) ([]netip.Addr, error) {
				calls++
				_, limit := q.Deadline()
				if !limit || name != dst.name+"." || tc.ipv6 && netw != "ip" || !tc.ipv6 && netw != "ip4" {
					t.Fatal("wrong lookup", limit, netw, name)
				}
				if tc.cancel {
					stop()
				}
				return tc.answers, tc.err
			})}
			pins := make(map[string]netip.Addr)
			got, err := p.resolve(ctx, dst, pins)
			if calls != 1 || (err == nil) != tc.want.IsValid() || got.Addr() != tc.want || pins[dst.name] != tc.want {
				t.Fatal(calls, got, err, pins)
			}
			if err == nil {
				changed := dst
				changed.port = 4433
				got, err = p.resolve(ctx, changed, pins)
				if calls != 1 || err != nil || got != netip.AddrPortFrom(tc.want, changed.port) {
					t.Fatal("did not pin numeric target", calls, got, err)
				}
			}
		})
	}
	for _, resolver := range []DestinationResolver{nil, (*net.Resolver)(nil), destinationLookup(nil)} {
		p := DestinationPolicy{Resolver: resolver}
		if _, err := p.resolve(t.Context(), dst, nil); err == nil {
			t.Fatal("implicit resolver")
		}
	}
	pins := make(map[string]netip.Addr)
	for i := range maxPinnedHosts {
		pins[string(rune(i))] = v4
	}
	p := DestinationPolicy{Resolver: destinationLookup(func(context.Context, string, string) ([]netip.Addr, error) {
		t.Fatal("resolved beyond pin limit")
		return nil, errFlow
	})}
	if _, err := p.resolve(t.Context(), dst, pins); err == nil {
		t.Fatal("exceeded pin limit")
	}
}
