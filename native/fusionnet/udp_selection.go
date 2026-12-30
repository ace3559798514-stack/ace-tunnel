package fusionnet

import (
	"context"
	"crypto/x509"
	"time"
)

// Keep UDP first on healthy and unmeasured paths. If at least 60 percent of
// the recent authenticated sequence positions are missing, a repaired echo
// alone isn't evidence that this lane can carry a normal stream.
const impairedReturn = 60

func closeAttempts(paths []attempt) {
	for i := range paths {
		paths[i].close()
	}
}

func usableLanes(paths []attempt) ([]attempt, int) {
	var loss [PathCount]int
	healthy, total := 0, 0
	for i, a := range paths {
		if a.feedback != nil {
			loss[i] = a.feedback.returnLoss()
		}
		if loss[i] < impairedReturn {
			healthy++
		}
		total += loss[i]
	}
	if healthy == 0 {
		return paths, total / len(paths)
	}
	if healthy == len(paths) {
		return paths, 0
	}
	// Never renumber a surviving DTLS lane. The group's membership mask
	// is built from its original physical slots only after this decision.
	good := paths[:0]
	for i := range paths {
		if loss[i] >= impairedReturn {
			paths[i].close()
		} else {
			good = append(good, paths[i])
		}
	}
	return good, 0
}

// Each (address family, physical port) is reserved once at the first valid
// datagram, before admission. A new socket on that port cannot reuse the same
// offer. Start with one port and stagger alternatives within the same deadline.
// Each proof must independently complete DTLS and both challenge sizes.
func probeDatagramGroup(ctx context.Context, o Candidate, demand int, roots *x509.CertPool) (attempt, []attempt) {
	const stagger = 315 * time.Millisecond
	const limit = min(PathCount, 3)
	trial, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan attempt, limit)
	launches, pending := 0, 0
	next := time.NewTimer(time.Hour)
	defer next.Stop()
	launch := func() {
		if launches >= limit || trial.Err() != nil {
			return
		}
		// A socket's read deadline can fire before the context's timer is
		// dispatched. Don't burn another one-use port in that final instant.
		if deadline, ok := trial.Deadline(); ok && time.Until(deadline) < 40*time.Millisecond && launches > 0 {
			return
		}
		slot := launches
		launches++
		pending++
		go func() {
			if err := trial.Err(); err != nil {
				results <- attempt{offer: o, slot: slot, err: err, phase: "open"}
				return
			}
			results <- tryPath(trial, o, slot, roots)
		}()
		if launches < limit {
			next.Reset(stagger)
		} else {
			next.Stop()
		}
	}
	last := attempt{offer: o, err: ErrNoPath, phase: "open"}
	rememberFailure := func(a attempt) {
		// Keep the furthest verified step. A second, silent port must
		// not erase the fact that the first completed its handshake.
		if a.phase == "probe" || last.phase == "open" ||
			a.phase == "dtls" && last.phase != "probe" {
			last = a
		}
	}
	var kept []attempt
	wanted := 1
	var tail <-chan time.Time
	refused := false
	launch()
search:
	for pending > 0 {
		select {
		case <-ctx.Done():
			break search
		case <-tail:
			break search
		case <-next.C:
			launch()
		case a := <-results:
			pending--
			if a.err != nil {
				if trustFailure(a.err) {
					refused = true
					break search
				}
				rememberFailure(a)
				// The shared UDP factory only binds a local socket here.
				// No port has been contacted if the network cannot bind.
				if a.phase == "open" && launches == 1 {
					break search
				}
				if pending == 0 {
					launch()
				}
				continue
			}
			if len(kept) == 0 {
				wanted = min(limit, a.budget(demand))
				timer := time.NewTimer(a.spareTimeout())
				defer timer.Stop()
				tail = timer.C
			} else if a.rtt > max(2*kept[0].rtt, kept[0].rtt+40*time.Millisecond) {
				a.close()
				if pending == 0 {
					launch()
				}
				continue
			}
			kept = append(kept, a)
			if len(kept) >= wanted {
				break search
			}
			if pending == 0 {
				launch()
			}
		}
	}
	cancel()
	// Close late successes, and never mask a certificate or peer error with
	// another port's success. No worker may survive the selection.
	for ; pending > 0; pending-- {
		a := <-results
		refused = refused || trustFailure(a.err)
		if a.err != nil {
			rememberFailure(a)
		}
		a.close()
	}
	if refused || ctx.Err() == context.Canceled {
		for i := range kept {
			kept[i].close()
		}
		last.err = ctx.Err()
		if refused {
			last.err = errPeer
		}
		return last, nil
	}
	if len(kept) == 0 {
		if ctx.Err() != nil {
			last.err = ctx.Err()
		}
		return last, nil
	}
	return kept[0], kept[1:]
}
