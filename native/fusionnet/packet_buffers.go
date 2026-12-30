package fusionnet

import "net"

// ConfigurePacketBuffers requests a modest bounded receive queue before traffic arrives. The OS may
// clamp requests; a failed socket option must not affect authentication or
// interrupt an existing association. Do not change global sysctl or privileges.
const packetReceiveBuffer = 1 << 20
const packetSendBuffer = 256 << 10

func ConfigurePacketBuffers(c net.PacketConn) {
	// At the initial masked-packet lookup, the server has a peer wrapper
	// with a nil embedded *net.UDPConn. Promoted SetReadBuffer/SetWriteBuffer
	// methods are unsafe until dialPeer creates the real socket. Configure
	// concrete sockets only; the node explicitly tunes every new peer.
	b, ok := c.(*net.UDPConn)
	if !ok || b == nil {
		return
	}
	_ = b.SetReadBuffer(packetReceiveBuffer)
	_ = b.SetWriteBuffer(packetSendBuffer)
}
