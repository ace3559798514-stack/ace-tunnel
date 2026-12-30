package fusionnet

import (
	"context"
	"io"
	"net/netip"
)

type destinationSession struct {
	ctx    context.Context
	policy DestinationPolicy
	pins   map[string]netip.Addr // owned by the sole uploader under Packets.recv
}

// Untrusted replies must carry a numeric source in the permitted family.
// An unrelated third-party adapter still defaults to baseline policy.
func (u *Packets) acceptsSource(addr netip.AddrPort) bool {
	if u == nil || !u.extended {
		return allowed(addr)
	}
	return publicDestination(addr, u.node == nil || u.node.policy.IPv6)
}

// readPacket requires the receive lock. A nil buf requests caller-owned
// storage. Only the optimized node socket can borrow storage until Send
// returns. Do not consult a resolver until a complete valid frame exists.
func (u *Packets) readPacket(buf []byte) ([]byte, netip.AddrPort, error) {
	hdr := u.header[:]
	var dst destination
	var addr netip.AddrPort
	if u.extended {
		var err error
		dst, err = readDestination(u.c)
		if err != nil {
			if err == errFlow {
				_ = u.Close()
			}
			return nil, netip.AddrPort{}, err
		}
		addr = netip.AddrPortFrom(dst.ip, dst.port)
		if dst.name != "" && u.node == nil || dst.name == "" && !u.acceptsSource(addr) {
			_ = u.Close()
			return nil, netip.AddrPort{}, errFlow
		}
		if _, err = io.ReadFull(u.c, hdr[6:]); err != nil {
			_ = u.Close()
			return nil, netip.AddrPort{}, err
		}
	} else {
		if n, err := io.ReadFull(u.c, hdr); err != nil {
			if n > 0 {
				_ = u.Close()
			}
			return nil, netip.AddrPort{}, err
		}
		addr = getAddr(hdr)
		if !allowed(addr) {
			_ = u.Close()
			return nil, netip.AddrPort{}, errFlow
		}
	}
	n := int(be.Uint16(hdr[6:]))
	if n < 1 || n > maxDatagram || buf != nil && n > len(buf) {
		_ = u.Close()
		return nil, netip.AddrPort{}, errFlow
	}
	if buf == nil {
		buf = make([]byte, n)
	}
	buf = buf[:n:n]
	if _, err := io.ReadFull(u.c, buf); err != nil {
		_ = u.Close()
		return nil, netip.AddrPort{}, err
	}
	if dst.name != "" {
		if u.node.pins == nil {
			u.node.pins = make(map[string]netip.Addr)
		}
		var err error
		addr, err = u.node.policy.resolve(u.node.ctx, dst, u.node.pins)
		if err != nil {
			_ = u.Close()
			return nil, netip.AddrPort{}, err
		}
	}
	return buf, addr, nil
}
