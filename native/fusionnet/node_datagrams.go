package fusionnet

import (
	"context"
	"io"
	"net/netip"
)

// Only the local node socket opts in. SendAddrPort must consume the bytes
// before returning. ReceiveAddrPort owns its storage until the following
// read. The public DatagramExit and Packets.Receive APIs retain their usual
// caller-owned semantics for clients and arbitrary third-party adapters.
type AddrPortExit interface {
	DatagramExit
	SendAddrPort([]byte, netip.AddrPort) error
	ReceiveAddrPort() ([]byte, netip.AddrPort, error)
}

func copyNodePackets(ctx context.Context, wire *Packets, socket AddrPortExit, upload bool, pay func(bool, int) bool) {
	if upload {
		// Exactly one decoder per stream. A corrupt length terminates the flow
		// before touching the payload or charging it.
		wire.recv.Lock()
		defer wire.recv.Unlock()
		var pkt [maxDatagram]byte
		hdr := wire.header[:]
		for ctx.Err() == nil {
			if _, err := io.ReadFull(wire.c, hdr); err != nil {
				return
			}
			dst := getAddr(hdr)
			n := int(be.Uint16(hdr[6:]))
			if n == 0 || n > len(pkt) || !allowed(dst) {
				return
			}
			if _, err := io.ReadFull(wire.c, pkt[:n]); err != nil || ctx.Err() != nil {
				return
			}
			if !pay(true, n) || socket.SendAddrPort(pkt[:n:n], dst) != nil {
				return
			}
		}
		return
	}
	for ctx.Err() == nil {
		pkt, src, err := socket.ReceiveAddrPort()
		if err != nil || ctx.Err() != nil || len(pkt) == 0 || len(pkt) > maxDatagram || !allowed(src) {
			return
		}
		if !pay(false, len(pkt)) || wire.sendChecked(pkt, src) != nil {
			return
		}
	}
}
