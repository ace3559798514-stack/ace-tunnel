//go:build compactpayload && !widepayload && !smallpayload && nativecover

package transport

// The v97 profile reserves 32 bytes for the authenticated outer envelope.
// 1334 + 10 packed stream + 37 DTLS + 32 envelope + 48 IPv6/UDP = 1461.
const Payload = 1334
