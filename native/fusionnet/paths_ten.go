//go:build tenpaths && fusionlab && nativecover && compactpayload && splitflows && !singletrial

package fusionnet

import "time"

// One authorization, ten independent DTLS associations. The benchmark
// uses only the existing three lab ports, with distinct connected tuples.
const (
	PathCount           = 10
	setupTimeout        = 11 * time.Second
	boundedTrialFlights = false
)
