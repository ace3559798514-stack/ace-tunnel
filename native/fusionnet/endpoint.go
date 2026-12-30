package fusionnet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"strconv"
	"strings"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
)

// EndpointConfig is one trusted node's transport policy. ServerName is a
// DNS certificate identity, independent of the addresses in Candidate.
// FirstPort is the TCP port and the first of PathCount consecutive UDP ports.
// To enable WebSocket ingress, set both WebsiteHost and WebsitePath. The
// outer TLS peer uses WebsiteHost and WebsiteRootCAs, independent of the
// inner node certificate. WebsitePort defaults to 443 when enabled.
//
// Each nil pool selects the system roots. NewSelector clones non-nil pools.
// Neither certificates nor endpoint settings are obtained from the peer.
type EndpointConfig struct {
	ServerName     string
	FirstPort      int
	RootCAs        *x509.CertPool
	WebsiteHost    string
	WebsitePath    string
	WebsitePort    int
	WebsiteRootCAs *x509.CertPool
}

// ErrEndpoint reports invalid or incomplete local endpoint configuration.
var ErrEndpoint = errors.New("invalid ACE endpoint configuration")

// Only the legacy entry points and zero-value Selector use example names.
func (ep *EndpointConfig) settings() EndpointConfig {
	if ep == nil {
		return EndpointConfig{ServerName: Name, FirstPort: FirstPort,
			WebsiteHost: WebsiteHost, WebsitePath: WebsitePath, WebsitePort: 443}
	}
	return *ep
}

// Require an unambiguous ASCII DNS name for both SNI and verification.
// Use IDNA A-labels for internationalized names. Literal IPs and wildcard
// patterns belong in neither field.
func endpointName(name string) bool {
	if len(name) > 253 || !strings.Contains(name, ".") {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := range len(label) {
			c := label[i]
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	last := name[strings.LastIndexByte(name, '.')+1]
	return last >= 'a' && last <= 'z' || last >= 'A' && last <= 'Z'
}

func endpointPath(path string) bool {
	if len(path) < 2 || len(path) > 256 || path[0] != '/' {
		return false
	}
	for _, part := range strings.Split(path[1:], "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
		for i := range len(part) {
			c := part[i]
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("-._~", rune(c))) {
				return false
			}
		}
	}
	return true
}

func (ep EndpointConfig) checked() (*EndpointConfig, error) {
	if !endpointName(ep.ServerName) || ep.FirstPort < 1 || ep.FirstPort > 65536-PathCount {
		return nil, ErrEndpoint
	}
	ep.ServerName = strings.ToLower(ep.ServerName)
	if ep.WebsiteHost == "" {
		if ep.WebsitePath != "" || ep.WebsitePort != 0 || ep.WebsiteRootCAs != nil {
			return nil, ErrEndpoint
		}
	} else {
		if !endpointName(ep.WebsiteHost) || !endpointPath(ep.WebsitePath) ||
			ep.WebsitePort < 0 || ep.WebsitePort > 65535 {
			return nil, ErrEndpoint
		}
		ep.WebsiteHost = strings.ToLower(ep.WebsiteHost)
		if ep.WebsitePort == 0 {
			ep.WebsitePort = 443
		}
	}
	return &ep, nil
}

func (ep EndpointConfig) websiteAuthority() string {
	if ep.WebsitePort == 443 {
		return ep.WebsiteHost
	}
	return net.JoinHostPort(ep.WebsiteHost, strconv.Itoa(ep.WebsitePort))
}

// NewSelector binds Dial and its website candidates to one immutable node.
// Create a separate selector for each node and local network.
func NewSelector(cfg EndpointConfig) (*Selector, error) {
	ep, err := cfg.checked()
	if err != nil {
		return nil, err
	}
	if ep.RootCAs != nil {
		ep.RootCAs = ep.RootCAs.Clone()
	}
	if ep.WebsiteRootCAs != nil {
		ep.WebsiteRootCAs = ep.WebsiteRootCAs.Clone()
	}
	return &Selector{endpoint: ep}, nil
}

// NewAcceptorForEndpoint binds server admission and website ingress to the
// configured names. The caller still owns listeners and supplies Authorize.
// The client trust pools have no role on the server.
func NewAcceptorForEndpoint(ctx context.Context, auth Authorize, hooks fusion.Hooks, cfg EndpointConfig) (*Acceptor, error) {
	ep, err := cfg.checked()
	if err != nil {
		return nil, err
	}
	ep.RootCAs, ep.WebsiteRootCAs = nil, nil
	a := newAcceptor(ctx, auth, hooks, ep)
	if a == nil {
		return nil, errPolicy
	}
	return a, nil
}

func (a *Acceptor) certificateName(cert tls.Certificate) (string, error) {
	if a == nil || a.ctx == nil || a.ctx.Err() != nil || len(cert.Certificate) == 0 || cert.PrivateKey == nil {
		return "", errPolicy
	}
	name := a.endpoint.settings().ServerName
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil || leaf.VerifyHostname(name) != nil {
		return "", ErrEndpoint
	}
	return name, nil
}

// TCPServerConfig builds a TLS 1.3 listener configuration for this node.
// Only a handshake offering the configured SNI can obtain the certificate.
func (a *Acceptor) TCPServerConfig(cert tls.Certificate) (*tls.Config, error) {
	name, err := a.certificateName(cert)
	if err != nil {
		return nil, err
	}
	cfg := TCPServerConfig(cert)
	cfg.Certificates = nil
	cfg.GetCertificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		if hello == nil || hello.ServerName != name {
			return nil, errPeer
		}
		return &cert, nil
	}
	return cfg, nil
}

// ServerConfig builds the matching DTLS configuration. Use it for every
// physical UDP slot before calling Accept with the zero-based slot index.
func (a *Acceptor) ServerConfig(cert tls.Certificate) (*dtls.Config, error) {
	name, err := a.certificateName(cert)
	if err != nil {
		return nil, err
	}
	cfg := secureConfig()
	cfg.GetCertificate = func(hello *dtls.ClientHelloInfo) (*tls.Certificate, error) {
		if hello == nil || hello.ServerName != name {
			return nil, errPeer
		}
		return &cert, nil
	}
	return cfg, nil
}
