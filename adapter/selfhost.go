package aceoutbound

import (
	"context"
	"strings"

	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
	"github.com/ace3559798514-stack/ace-tunnel/selfhost"
)

// SelfHostedNode is a trusted host binding for one outbound tag. It is never
// parsed from the outbound JSON. Construct the issuer and selector for the
// same node, with independently verified certificate identities.
type SelfHostedNode struct {
	Issuer     *selfhost.Client
	Selector   *fusionnet.Selector
	Candidates []fusionnet.Candidate
	Mode       string // auto, udp4, udp6, tcp4 or tcp6
	Demand     int
}

// NewSelfHostedProvider snapshots a set of explicit outbound tags. Each
// acquisition requests exactly one ticket before starting native selection.
// An unknown tag, a canceled request or an invalid plan never contacts the
// issuer. Recreate bindings on credential or endpoint changes.
func NewSelfHostedProvider(nodes map[string]SelfHostedNode) (Provider, error) {
	if len(nodes) == 0 {
		return nil, ErrBinding
	}
	type plan struct {
		issuer selfhost.Client
		dial   func(context.Context, string) (*fusionnet.Client, fusionnet.Choice, error)
	}
	plans := make(map[string]plan, len(nodes))
	for tag, node := range nodes {
		if tag == "" || strings.TrimSpace(tag) != tag || node.Issuer == nil || node.Selector == nil {
			return nil, ErrBinding
		}
		dial, err := node.Selector.PrepareDial(node.Candidates, node.Mode, node.Demand)
		if err != nil {
			return nil, ErrBinding
		}
		plans[tag] = plan{issuer: *node.Issuer, dial: dial}
	}
	return func(ctx context.Context, tag string) (*fusionnet.Client, error) {
		p, ok := plans[tag]
		if !ok || ctx == nil {
			return nil, ErrBinding
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ticket, err := p.issuer.Ticket(ctx)
		if err != nil {
			return nil, err
		}
		client, _, err := p.dial(ctx, ticket)
		if err != nil || client == nil || ctx.Err() != nil {
			if client != nil {
				_ = client.Close()
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, ErrUnavailable
		}
		return client, nil
	}, nil
}
