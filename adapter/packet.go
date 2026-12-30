package aceoutbound

import (
	"io"
	"net"
	"net/netip"
	"strings"

	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
	M "github.com/sagernet/sing/common/metadata"
)

type packetConn struct {
	*fusionnet.Packets
	extended bool
}

var _ net.PacketConn = (*packetConn)(nil)

// Reject ambiguous metadata before calling Socksaddr.String. The native
// codec and exit independently enforce the full destination policy.
func checkedDestination(dst M.Socksaddr) (M.Socksaddr, error) {
	if dst.Port == 0 || dst.IsIP() == dst.IsDomain() || dst.Addr.Zone() != "" {
		return M.Socksaddr{}, ErrDestination
	}
	if dst.IsIP() {
		dst = dst.Unwrap()
		if dst.IsIPv4() && !fusionnet.CanRelayIP(dst.Addr) || !dst.Addr.IsGlobalUnicast() || dst.Addr.IsPrivate() {
			return M.Socksaddr{}, ErrDestination
		}
	} else {
		host := strings.TrimSuffix(dst.Fqdn, ".")
		if !strings.Contains(host, ".") || strings.Contains(host, "_") || !M.IsDomainName(dst.Fqdn) {
			return M.Socksaddr{}, ErrDestination
		}
		if _, err := netip.ParseAddr(host); err == nil {
			return M.Socksaddr{}, ErrDestination
		}
	}
	return dst, nil
}

func packetTarget(addr net.Addr) (M.Socksaddr, error) {
	switch a := addr.(type) {
	case M.Socksaddr:
		return checkedDestination(a)
	case *M.Socksaddr:
		if a != nil {
			return checkedDestination(*a)
		}
	case *net.UDPAddr:
		if a != nil && a.Port > 0 && a.Port <= 65535 && a.Zone == "" {
			ip, ok := netip.AddrFromSlice(a.IP)
			if ok {
				return checkedDestination(M.Socksaddr{Addr: ip.Unmap(), Port: uint16(a.Port)})
			}
		}
	}
	return M.Socksaddr{}, ErrDestination
}

func (p *packetConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if len(b) < 1 || len(b) > 2048 {
		return 0, ErrPacketSize
	}
	dst, err := packetTarget(addr)
	if err != nil {
		return 0, err
	}
	if !p.extended && !dst.IsIPv4() {
		return 0, ErrExtendedUDP
	}
	if err = p.Send(b, dst.String()); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (p *packetConn) ReadFrom(b []byte) (int, net.Addr, error) {
	data, src, err := p.Receive()
	if err != nil {
		return 0, nil, err
	}
	a, err := netip.ParseAddrPort(src)
	if err != nil {
		_ = p.Close()
		return 0, nil, ErrDestination
	}
	n := copy(b, data)
	if n != len(data) {
		err = io.ErrShortBuffer
	}
	return n, net.UDPAddrFromAddrPort(a), err
}
