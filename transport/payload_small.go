//go:build smallpayload && !widepayload

package transport

// For a controlled experiment below the IPv6 minimum MTU, including
// all framing costs. Both sides verify this size during negotiation.
const Payload = 1160
