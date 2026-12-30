package fusionnet

import (
	"encoding/base64"
	"net"
	"testing"

	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
)

func TestAllNegotiatedUDPWidthsRecover(t *testing.T) {
	if !adaptivePaths {
		h := linkPolicy(fusion.Hooks{}, PathCount)
		if !h.Recovering || h.JoinCode != 0 || h.StreamLimit != 0 || h.SlotBlocks != 0 {
			t.Fatal("fixed datagram profile lost its defaults")
		}
		return
	}
	for code := byte(1); code <= byte((1<<PathCount)-1); code++ {
		h := linkPolicy(fusion.Hooks{}, profileTag|code)
		if !h.Recovering || h.JoinCode != profileTag|code {
			t.Fatalf("missing recovery on %#x", code)
		}
		if widthOf(profileTag|code) > 1 && (h.StreamLimit != 0 || h.SlotBlocks != 0) {
			t.Fatalf("multi-lane budget unexpectedly changed: %#x", code)
		}
	}
}

// Reproduce the node's initial unauthenticated packet wrapper exactly:
// the promoted socket-option methods exist, but UDPConn is not assigned
// until after successful envelope authentication.
type initialPeerWrapper struct{ *net.UDPConn }

func TestPacketBufferRequestsAreBoundedAndBestEffort(t *testing.T) {
	if packetReceiveBuffer != 1<<20 || packetSendBuffer != 256<<10 {
		t.Fatal("unexpected budget")
	}
	wrapper := &initialPeerWrapper{}
	ConfigurePacketBuffers(wrapper)
	var nilSocket *net.UDPConn
	ConfigurePacketBuffers(nilSocket)
	ConfigurePacketBuffers(new(wireSample))
	key := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	if _, err := MaskPackets(wrapper, key, 0, true); err != nil {
		t.Fatalf("initial packet mask: %v", err)
	}
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ConfigurePacketBuffers(c)
}
