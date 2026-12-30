//go:build adaptivepaths && nativecover && compactpayload && splitflows && !tenpaths && !singletrial

package fusionnet

import "time"

// Both ends explicitly opt into a different authenticated protocol.
// A v98 server cannot treat a partial group as a completed session.
const (
	Protocol            = "ace-fusion-v106"
	recordMTU           = 1413 - envelopeSize
	independentFlows    = true
	adaptivePaths       = true
	PathCount           = 3
	setupTimeout        = 11 * time.Second
	boundedTrialFlights = true
)
