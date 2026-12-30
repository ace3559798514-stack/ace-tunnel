//go:build nativecover && compactpayload && splitflows && !adaptivepaths

package fusionnet

const Protocol = "ace-fusion-v98"
const recordMTU = 1413 - envelopeSize
const independentFlows = true
