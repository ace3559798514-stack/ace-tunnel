//go:build widepayload

package transport

// Separate lab-only binaries. MTU 1400, 37 bytes for DTLS AES-GCM,
// 24 bytes for the ACE stream header. Never negotiate this with a 1280 peer.
const Payload = 1336
