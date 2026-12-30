//go:build singletrial && fusionlab

package fusionnet

import "time"

const (
 PathCount = 1
 setupTimeout=11*time.Second
 boundedTrialFlights=true
)
