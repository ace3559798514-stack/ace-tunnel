//go:build !singletrial && !tenpaths && !adaptivepaths

package fusionnet

import "time"

const (
	PathCount           = 3
	setupTimeout        = 7 * time.Second
	boundedTrialFlights = false
)
