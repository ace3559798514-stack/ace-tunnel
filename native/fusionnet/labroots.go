//go:build fusionlab

package fusionnet

import (
	"context"
	"crypto/x509"
	"net/netip"
)

const AdaptiveFixture = adaptivePaths

func (c *Client) SelectedFixture() int {
	if adaptivePaths {
		return int(c.selection & 7)
	}
	return (1 << PathCount) - 1
}

// Test-only trust root for the one-use peer exchanged over the management
// channel. This symbol must never be linked into a distributed application.
func DialFixture(ctx context.Context, ip netip.Addr, ticket string, open OpenSocket, roots *x509.CertPool) (*Client, error) {
	if roots == nil {
		return nil, errPeer
	}
	return dial(ctx, ip, ticket, open, roots)
}

// Only the temporary isolated peers receive this root out of band. Keep
// the production selector free of user-supplied trust anchors.
func (s *Selector) DialFixture(ctx context.Context, offers []Candidate, mode, ticket string, demand int, roots *x509.CertPool) (*Client, Choice, error) {
	if roots == nil {
		return nil, Choice{}, errPeer
	}
	return s.dial(ctx, offers, mode, ticket, demand, roots)
}

// Snapshot after all test streams have opened and before any can close.
func (c *Client) ActiveFlowsFixture() []int {
	c.load.mu.Lock()
	defer c.load.mu.Unlock()
	return append([]int(nil), c.load.active[:len(c.links)]...)
}
