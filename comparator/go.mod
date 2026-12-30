module local.invalid/ace-comparison

go 1.26.0

replace acevpn.local/hy2 => ../native

replace ace.local/transport => ..

replace ace.local/loopback => ../loopback

replace github.com/pion/dtls/v3 => ../deps/pion-dtls

replace github.com/pion/transport/v5 => ../deps/pion-transport

require (
	ace.local/loopback v0.0.0
	ace.local/transport v0.0.0
	acevpn.local/hy2 v0.0.0
	github.com/apernet/hysteria/core/v2 v2.14.1
	github.com/coder/websocket v1.8.14
	github.com/pion/dtls/v3 v3.1.14
	github.com/sagernet/sing v0.9.7-0.20260929150544-0ad23b637bd4
	github.com/sagernet/smux v1.5.50-sing-box-mod.1
	golang.org/x/sys v0.47.0
)

require (
	github.com/andybalholm/brotli v1.1.0 // indirect
	github.com/apernet/quic-go v0.65.1-0.20261109005002-2895f039137a // indirect
	github.com/klauspost/compress v1.20.2 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/transport/v5 v5.0.0 // indirect
	github.com/quic-go/qpack v0.6.0 // indirect
	github.com/refraction-networking/utls v1.8.2 // indirect
	github.com/stretchr/objx v0.5.3 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/crypto v0.54.0 // indirect
	golang.org/x/exp v0.0.0-20260410095643-746e56fc9e2f // indirect
	golang.org/x/net v0.57.0 // indirect
	golang.org/x/text v0.40.0 // indirect
)
