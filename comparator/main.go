//go:build windows && fusionlab

// Local-only comparison. No profile, DNS lookup, route change or internet exit.
// One subprocess owns one or two ephemeral IPv6 loopback sockets and a memory source.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"runtime"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
	ace "github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
	hc "github.com/apernet/hysteria/core/v2/client"
	hs "github.com/apernet/hysteria/core/v2/server"
	"golang.org/x/sys/windows"
)

const target = "1.1.1.1:443" // opaque test label, never dialed
const blockSize = 65536
const rate = 250000000

var bad = errors.New("local experiment rejected")

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func check(ok bool) {
	if !ok {
		panic(bad)
	}
}
func socket() *net.UDPConn {
	c, e := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	must(e)
	return c
}
func key() string {
	var b [32]byte
	_, e := rand.Read(b[:])
	must(e)
	return base64.RawURLEncoding.EncodeToString(b[:])
}
func cpu() float64 {
	var a, b, k, u windows.Filetime
	must(windows.GetProcessTimes(windows.CurrentProcess(), &a, &b, &k, &u))
	ticks := func(t windows.Filetime) uint64 { return uint64(t.HighDateTime)<<32 | uint64(t.LowDateTime) }
	return float64(ticks(k)+ticks(u)) * 1e-7
}
func cert() tls.Certificate {
	k, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(e)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(3), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{ace.Name}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, e := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	must(e)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}
}

type hello struct {
	Ports        []int
	Cert         []byte
	Ticket, Mask string
}
type input struct {
	Ports []int
	MiB   int
	Kind  string
}

func streamCount(n int) int {
	if n == 1 {
		return 1
	}
	check(n == 2)
	return 4
}

type source struct {
	ticket string
	bytes  int
	done   chan error
}

func (s *source) Authenticate(a net.Addr, t string, _ uint64) (bool, string) {
	return t == s.ticket && a.(*net.UDPAddr).IP.IsLoopback(), "lab"
}
func (s *source) UDP(*hs.RequestInfo, string) (hs.UDPConn, error) { return nil, bad }
func (s *source) CheckUDP(*hs.RequestInfo, string) error          { return bad }
func (s *source) TCP(_ *hs.RequestInfo, dst string) (net.Conn, error) {
	if dst != target {
		return nil, bad
	}
	local, peer := net.Pipe()
	go func() {
		defer peer.Close()
		var request [1]byte
		if _, e := io.ReadFull(peer, request[:]); e != nil || request[0] < 71 || request[0] > 74 {
			s.done <- bad
			return
		}
		buf := make([]byte, blockSize)
		for i := range buf {
			buf[i] = byte(i * 113)
		}
		paced := os.Getenv("ACE_LOOPBACK_UNPACED") != "1"
		start := time.Now()
		for off := 0; off < s.bytes; off += len(buf) {
			if paced {
				when := start.Add(time.Duration(int64(off) * 8 * int64(time.Second) / rate))
				if dt := time.Until(when); dt > 0 {
					time.Sleep(dt)
				}
			}
			buf[0] = byte(off / blockSize)
			buf[1] = request[0]
			n, e := peer.Write(buf)
			if e != nil || n != len(buf) {
				s.done <- bad
				return
			}
		}
		s.done <- nil
		_, _ = io.Copy(io.Discard, peer)
	}()
	return local, nil
}
func peer() {
	dec := json.NewDecoder(os.Stdin)
	enc := json.NewEncoder(os.Stdout)
	var in input
	must(dec.Decode(&in))
	n := streamCount(len(in.Ports))
	check(in.MiB == 128 || in.MiB == 4)
	identity := cert()
	g := hello{nil, identity.Certificate[0], key(), key()}
	src := &source{g.Ticket, (in.MiB << 20) / n, make(chan error, n)}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var a *ace.Acceptor
	if in.Kind == "ace" {
		ex := ace.Exit{TCP: func(_ context.Context, a netip.AddrPort) (net.Conn, error) { return src.TCP(nil, a.String()) }, UDP: func(context.Context) (ace.DatagramExit, error) { return nil, bad }, Pay: func(bool, int) bool { return true }}
		a = ace.NewAcceptor(ctx, func(t string) (context.Context, ace.Exit, func(), error) {
			if t != g.Ticket {
				return nil, ace.Exit{}, nil, bad
			}
			return ctx, ex, func() {}, nil
		}, fusion.Hooks{})
		defer a.Close()
	}
	for slot, port := range in.Ports {
		check(port > 0 && port < 65536)
		c := socket()
		defer c.Close()
		g.Ports = append(g.Ports, c.LocalAddr().(*net.UDPAddr).Port)
		expected := &net.UDPAddr{IP: net.IPv6loopback, Port: port}
		switch in.Kind {
		case "hy2":
			s, e := hs.NewServer(&hs.Config{Conn: c, Authenticator: src, Outbound: src, TLSConfig: hs.TLSConfig{Certificates: []tls.Certificate{identity}}})
			must(e)
			defer s.Close()
			go func() { _ = s.Serve() }()
		case "ace":
			pc, e := ace.MaskPackets(c, g.Mask, slot, true)
			must(e)
			s, e := dtls.Server(pc, expected, ace.ServerConfig(identity))
			must(e)
			defer s.Close()
			go func() { must(s.HandshakeContext(ctx)); must(a.Accept(s, slot)) }()
		default:
			panic(bad)
		}
	}
	must(enc.Encode(g))
	var command string
	must(dec.Decode(&command))
	check(command == "begin")
	base := cpu()
	must(enc.Encode("ready"))
	must(dec.Decode(&command))
	check(command == "end")
	for range n {
		must(<-src.done)
	}
	must(enc.Encode(cpu() - base))
	must(dec.Decode(&command))
	check(command == "stop")
}

type loop struct {
	*net.UDPConn
	real, logical *net.UDPAddr
}

func (l *loop) WriteTo(b []byte, d net.Addr) (int, error) {
	if d.String() != l.logical.String() {
		return 0, bad
	}
	return l.UDPConn.WriteTo(b, l.real)
}
func (l *loop) ReadFrom(b []byte) (int, net.Addr, error) {
	n, from, e := l.UDPConn.ReadFromUDP(b)
	if e != nil {
		return n, nil, e
	}
	if !from.IP.IsLoopback() || from.Port != l.real.Port {
		return 0, nil, bad
	}
	return n, l.logical, nil
}

type factory struct {
	c    *net.UDPConn
	addr *net.UDPAddr
}

func (f factory) New(dst net.Addr) (net.PacketConn, error) {
	if dst.String() != f.addr.String() {
		return nil, bad
	}
	return f.c, nil
}

type tunnel interface {
	TCP(string) (net.Conn, error)
	Close() error
}

func connect(ctx context.Context, kind string, udp []*net.UDPConn, h hello) []tunnel {
	leaf, e := x509.ParseCertificate(h.Cert)
	must(e)
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	check(len(h.Ports) == len(udp))
	remote := func(slot int) *net.UDPAddr { return &net.UDPAddr{IP: net.IPv6loopback, Port: h.Ports[slot]} }
	if kind == "hy2" {
		var clients []tunnel
		for slot, c := range udp {
			addr := remote(slot)
			cli, _, e := hc.NewClient(&hc.Config{ConnFactory: factory{c, addr}, Auth: h.Ticket, ServerAddr: addr, TLSConfig: hc.TLSConfig{ServerName: ace.Name, RootCAs: roots}})
			must(e)
			clients = append(clients, cli)
		}
		return clients
	}
	open, e := ace.WithPacketMask(func(dst *net.UDPAddr) (net.PacketConn, error) {
		slot := dst.Port - ace.FirstPort
		if !dst.IP.IsLoopback() || slot < 0 || slot >= len(udp) {
			return nil, bad
		}
		return &loop{udp[slot], remote(slot), dst}, nil
	}, h.Ticket, h.Mask)
	must(e)
	var sel ace.Selector
	cli, choice, e := sel.DialFixture(ctx, []ace.Candidate{{Network: "udp6", Address: netip.AddrPortFrom(netip.IPv6Loopback(), ace.FirstPort), OpenUDP: open}}, "udp6", h.Ticket, streamCount(len(udp)), roots)
	must(e)
	check(choice.Paths == len(udp))
	return []tunnel{cli}
}
func run(kind string, mib int) {
	ctx, cancel := context.WithTimeout(context.Background(), 33*time.Second)
	defer cancel()
	lanes := 1
	if os.Getenv("ACE_LOOPBACK_DUAL") == "1" {
		lanes = 2
		check(os.Getenv("ACE_LOOPBACK_UNPACED") == "1")
	}
	n := streamCount(lanes)
	var udp []*net.UDPConn
	var ports []int
	for range lanes {
		u := socket()
		defer u.Close()
		udp = append(udp, u)
		ports = append(ports, u.LocalAddr().(*net.UDPAddr).Port)
	}
	exe, e := os.Executable()
	must(e)
	p := exec.CommandContext(ctx, exe, "peer")
	p.Stderr = os.Stderr
	w, e := p.StdinPipe()
	must(e)
	defer w.Close()
	r, e := p.StdoutPipe()
	must(e)
	must(p.Start())
	defer func() {
		if p.ProcessState == nil {
			_ = p.Process.Kill()
			_ = p.Wait()
		}
	}()
	enc, dec := json.NewEncoder(w), json.NewDecoder(r)
	must(enc.Encode(input{ports, mib, kind}))
	var h hello
	must(dec.Decode(&h))
	clients := connect(ctx, kind, udp, h)
	for _, c := range clients {
		defer c.Close()
	}
	var streams []net.Conn
	for i := range n {
		stream, e := clients[i%len(clients)].TCP(target)
		must(e)
		defer stream.Close()
		must(stream.SetDeadline(time.Now().Add(25 * time.Second)))
		streams = append(streams, stream)
	}
	if kind == "ace" && lanes == 2 {
		flows := clients[0].(*ace.Client).ActiveFlowsFixture()
		check(len(flows) == 2 && flows[0] == 2 && flows[1] == 2)
	}
	must(enc.Encode("begin"))
	var ready string
	must(dec.Decode(&ready))
	check(ready == "ready")
	done := make(chan struct{}, n)
	start := time.Now()
	for i, stream := range streams {
		go func() {
			buf := make([]byte, blockSize)
			marker := byte(i + 71)
			_, e := stream.Write([]byte{marker})
			must(e)
			for off := 0; off < (mib<<20)/n; off += len(buf) {
				_, e = io.ReadFull(stream, buf)
				must(e)
				check(buf[0] == byte(off/blockSize) && buf[1] == marker)
				for j := 2; j < len(buf); j++ {
					check(buf[j] == byte(j*113))
				}
			}
			done <- struct{}{}
		}()
	}
	for range n {
		<-done
	}
	elapsed := time.Since(start).Seconds()
	must(enc.Encode("end"))
	var sec float64
	must(dec.Decode(&sec))
	check(sec > 0)
	must(enc.Encode("stop"))
	must(p.Wait())
	fmt.Printf("%s,%d,%.6f,%.3f,%.7f,%.4f,%d,%d\n", kind, mib, elapsed, float64(mib<<20)*8e-6/elapsed, sec, sec*1024/float64(mib), lanes, n)
}
func main() {
	runtime.GOMAXPROCS(1)
	time.AfterFunc(90*time.Second, func() { os.Exit(77) })
	if len(os.Args) == 2 && os.Args[1] == "peer" {
		peer()
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "smoke" {
		run("hy2", 4)
		run("ace", 4)
		return
	}
	check(len(os.Args) == 1)
	fmt.Println("transport,MiB,seconds,Mbps,server_cpu_s,cpu_s_per_GiB,lanes,streams")
	order := []string{"hy2", "ace", "ace", "hy2"}
	if os.Getenv("ACE_LOOPBACK_REVERSE") == "1" {
		order = []string{"ace", "hy2", "hy2", "ace"}
	}
	for _, kind := range order {
		run(kind, 128)
	}
}
