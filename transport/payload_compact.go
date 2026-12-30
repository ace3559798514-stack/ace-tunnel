//go:build compactpayload && !widepayload && !smallpayload && !nativecover

package transport

// Separate, explicitly matched probe image only. 1366 bytes of real data,
// 10 bytes packed stream header, 37 bytes DTLS, 48 bytes IPv6/UDP = 1461.
const Payload = 1366
