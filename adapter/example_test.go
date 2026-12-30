package aceoutbound_test

import (
	"crypto/x509"

	ace "github.com/ace3559798514-stack/ace-tunnel/adapter"
	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
	"github.com/ace3559798514-stack/ace-tunnel/selfhost"
	"github.com/sagernet/sing-box/adapter/outbound"
)

// The embedding application supplies trusted configuration and network-bound
// socket callbacks. Load the long-lived token from protected storage and
// provide a separate binding for each permitted outbound tag.
func ExampleNewSelfHostedProvider() {
	bind := func(registry *outbound.Registry, secret string, issuerRoots *x509.CertPool,
		cfg fusionnet.EndpointConfig, offers []fusionnet.Candidate) error {
		issuer, err := selfhost.NewClient("https://issuer.example.invalid/v1/ticket", secret, issuerRoots)
		if err != nil {
			return err
		}
		selector, err := fusionnet.NewSelector(cfg)
		if err != nil {
			return err
		}
		provider, err := ace.NewSelfHostedProvider(map[string]ace.SelfHostedNode{
			"edge-one": {
				Issuer: issuer, Selector: selector, Candidates: offers,
				Mode: "auto", Demand: 1,
			},
		})
		if err != nil {
			return err
		}
		return ace.Register(registry, provider)
	}
	_ = bind // Call during registry setup, before parsing the outbound.
}
