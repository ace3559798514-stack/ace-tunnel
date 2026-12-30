module ace.local/loopback

go 1.25.0

replace ace.local/transport => ..

require (
	ace.local/transport v0.0.0
	github.com/pion/dtls/v3 v3.1.14
	github.com/pion/logging v0.2.4
	github.com/pion/transport/v5 v5.0.0
	golang.org/x/crypto v0.54.0
	golang.org/x/net v0.57.0
	golang.org/x/sys v0.47.0
)

replace github.com/pion/dtls/v3 => ../deps/pion-dtls
replace github.com/pion/transport/v5 => ../deps/pion-transport
