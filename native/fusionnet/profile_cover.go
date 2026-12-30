//go:build nativecover && compactpayload && !splitflows

package fusionnet

const Protocol = "ace-fusion-v97"
const recordMTU = 1413 - envelopeSize
