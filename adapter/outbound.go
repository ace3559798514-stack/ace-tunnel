// Package aceoutbound is an opt-in downstream sing-box adapter. The host
// owns authentication, transport choice, socket routing and authorization.
package aceoutbound

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const Type = "ace-tunnel"

var (
	_ adapter.Outbound                = (*Outbound)(nil)
	_ adapter.Lifecycle               = (*Outbound)(nil)
	_ adapter.InterfaceUpdateListener = (*Outbound)(nil)

	ErrBinding     = errors.New("ACE outbound needs an explicit host binding")
	ErrUnavailable = errors.New("authorized ACE client unavailable")
	ErrDestination = errors.New("invalid or unsupported ACE destination")
	ErrExtendedUDP = errors.New("destination requires an extended UDP association")
	ErrPacketSize  = errors.New("ACE datagrams require 1 to 2048 payload bytes")
)

// Provider supplies a dedicated, already authorized client for this tag.
// Ownership transfers to the outbound. Respect cancellation, bind only
// authorized tags, and never return a client shared with other consumers.
// The context lives until Reset, Close, or abandonment during acquisition.
type Provider func(context.Context, string) (*fusionnet.Client, error)

// Options contains no account, credential, endpoint or routing authority.
type Options struct {
	// Also use operation 4 when the initial UDP hint is IPv4 or empty.
	// Needed for mixed-destination associations on an enabled server.
	ExtendedUDP bool `json:"extended_udp,omitempty"`
}

// Register binds one host-supplied provider to a private registry during
// setup. There is no package init hook or global registration.
func Register(registry *outbound.Registry, provider Provider) error {
	if registry == nil || provider == nil {
		return ErrBinding
	}
	if _, exists := registry.CreateOptions(Type); exists {
		return errors.New("ACE outbound already registered")
	}
	outbound.Register[Options](registry, Type, func(ctx context.Context, _ adapter.Router, _ log.ContextLogger, tag string, options Options) (adapter.Outbound, error) {
		return New(ctx, tag, options, provider)
	})
	return nil
}

type Outbound struct {
	outbound.Adapter
	ctx      context.Context
	provider Provider
	options  Options
	stop     func() bool
	mu       sync.Mutex
	closed   bool
	current  *generation
	// Bound worker count even when callers cancel non-contextual opens.
	pending chan struct{}
}

func New(ctx context.Context, tag string, options Options, provider Provider) (*Outbound, error) {
	if ctx == nil || tag == "" || provider == nil {
		return nil, ErrBinding
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o := &Outbound{
		Adapter: outbound.NewAdapter(Type, tag, []string{N.NetworkTCP, N.NetworkUDP}, nil),
		ctx:     ctx, provider: provider, options: options, pending: make(chan struct{}, 160),
	}
	o.stop = context.AfterFunc(ctx, func() { _ = o.retire(true) })
	return o, nil
}

func (o *Outbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage == adapter.StartStateInitialize {
		if scope == nil {
			return ErrBinding
		}
		scope.Add(o.Close)
	}
	return nil
}

func (o *Outbound) MultiplexEnabled() bool           { return true }
func (o *Outbound) InterfaceUpdated(context.Context) { _ = o.Reset() }

// Reset invalidates the current client and pending opens. The next caller
// must obtain a fresh authorized client. No interrupted data is replayed.
func (o *Outbound) Reset() error { return o.retire(false) }

func (o *Outbound) Close() error {
	o.stop()
	return o.retire(true)
}

func (o *Outbound) DialContext(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
	switch network {
	case "tcp", "udp":
	case "tcp4", "udp4", "tcp6", "udp6":
		// The wire carries no family preference for named targets.
		if !dst.IsIP() || (network[3] == '4') != dst.Addr.Unmap().Is4() {
			return nil, ErrDestination
		}
	default:
		return nil, N.ErrUnknownNetwork
	}
	dst, err := checkedDestination(dst)
	if err != nil {
		return nil, err
	}
	if N.NetworkName(network) == N.NetworkUDP {
		pc, err := o.ListenPacket(ctx, dst)
		if err != nil {
			return nil, err
		}
		return bufio.NewBindPacketConn(pc, dst), nil
	}
	return open(ctx, o, func(client *fusionnet.Client) (net.Conn, error) {
		if dst.IsIPv4() {
			return client.TCP(dst.String())
		}
		return client.TCPExtended(dst.String())
	})
}

func (o *Outbound) ListenPacket(ctx context.Context, hint M.Socksaddr) (net.PacketConn, error) {
	extended := o.options.ExtendedUDP
	if hint != (M.Socksaddr{}) {
		dst, err := checkedDestination(hint)
		if err != nil {
			return nil, err
		}
		extended = extended || !dst.IsIPv4()
	}
	p, err := open(ctx, o, func(client *fusionnet.Client) (*fusionnet.Packets, error) {
		if extended {
			return client.PacketsExtended()
		}
		return client.Packets()
	})
	if err != nil {
		return nil, err
	}
	return &packetConn{Packets: p, extended: extended}, nil
}
