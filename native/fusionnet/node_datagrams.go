package fusionnet

import (
	"context"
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
		for ctx.Err() == nil {
			b, dst, err := wire.readPacket(pkt[:])
			if err != nil || ctx.Err() != nil {
				return
			}
			if !pay(true, len(b)) || ctx.Err() != nil || socket.SendAddrPort(b, dst) != nil {
				return
			}
		}
		return
	}
	for ctx.Err() == nil {
		pkt, src, err := socket.ReceiveAddrPort()
		if err != nil || ctx.Err() != nil || len(pkt) == 0 || len(pkt) > maxDatagram || !wire.acceptsSource(src) {
			return
		}
		if !pay(false, len(pkt)) || ctx.Err() != nil || wire.sendChecked(pkt, src) != nil {
			return
		}
	}
}
