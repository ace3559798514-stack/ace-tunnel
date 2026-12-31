package transport

import (
	"math"
	"time"
)

type Options struct {
	// Slow-start rescue is used only on an explicitly selected, impaired
	// single path. It changes scheduling and never the on-wire profile.
	ImpairedPath                                                                                 bool
	IndependentPath                                                                              bool
	Fusion                                                                                       bool
	FreshReturn                                                                                  bool
	EfficientTrain                                                                               bool
	ProbeSparse                                                                                  bool
	DualClock                                                                                    bool
	RetryClock                                                                                   bool
	TrackLoss                                                                                    bool
	EvenFeedback                                                                                 bool
	EvenPacing                                                                                   bool
	Sustain                                                                                      bool
	Cruise                                                                                       bool
	Calibrate                                                                                    bool
	Arrival                                                                                      bool
	ResponseCurve                                                                                bool
	Acquire                                                                                      bool
	Rebound                                                                                      bool
	Rejoin                                                                                       bool
	Marginal                                                                                     bool
	Stride                                                                                       bool
	TargetRepair, RelaxACK                                                                       bool
	TimerCredit                                                                                  bool
	Envelope                                                                                     bool
	RateSweep                                                                                    bool
	CapacityPacing                                                                               bool
	ProbeService                                                                                 bool
	ClockPacing                                                                                  bool
	Pulse                                                                                        bool
	RapidProbe                                                                                   bool
	SparseRing                                                                                   bool
	FastIndex                                                                                    bool
	SegmentGroup                                                                                 int
	TrackDelivery                                                                                bool
	Cohorts                                                                                      bool
	RateHistory                                                                                  bool
	GapRepair                                                                                    bool
	Forecast, AdaptiveACK, AdaptiveFEC, DynamicFlows, Batch, Wide, Recovery, DeepBuffer, MaskACK bool
}

func Adaptive() Options {
	return Options{Forecast: true, AdaptiveACK: true, AdaptiveFEC: true, DynamicFlows: true, Batch: true}
}

// Efficient keeps parity opt-in while its gain under contention is unproven.
func Efficient() Options { o := Adaptive(); o.AdaptiveFEC = false; return o }

// Wide is opt-in on BOTH peers. Larger flight limits do not enlarge the
// initial congestion window and use delay feedback to exit startup.
func Wide() Options { o := Efficient(); o.Wide = true; return o }

// Resilient retains Wide's wire format and bounded buffering. Only the lab
// opts in; existing sessions continue to use their original controller.
func Resilient() Options { o := Wide(); o.Recovery = true; return o }

// DeepResilient is an explicitly negotiated lab profile. Flight remains
// bounded at 8192 frames; only reorder/feed credit is increased to 20 MiB.
func DeepResilient() Options { o := Resilient(); o.DeepBuffer = true; return o }
func Selective() Options     { o := DeepResilient(); o.MaskACK = true; return o }
func Measured() Options      { o := Selective(); o.RateHistory = true; o.GapRepair = true; return o }
func Cohort() Options        { o := Measured(); o.Cohorts = true; return o }
func Stable() Options        { o := Cohort(); o.TrackDelivery = true; return o }
func Indexed() Options       { o := Stable(); o.FastIndex = true; return o }
func Rapid() Options         { o := Sparse(); o.RapidProbe = true; return o }
func Pulse() Options         { o := Rapid(); o.Pulse = true; return o }
func Clocked() Options       { o := Rapid(); o.ClockPacing = true; return o }
func (o Options) flight() int {
	if o.Wide {
		return MaxOutstanding * 2
	}
	return MaxOutstanding
}
func (o Options) capacity() int {
	if o.sparse() {
		return SparseBytes
	}
	if o.Wide && o.DeepBuffer {
		return o.flight() * Payload * 2
	}
	return o.flight() * Payload
}
func (o Options) setting() byte {
	if o.arrivalEnabled() {
		return 31
	}
	if o.sparse() {
		return 15
	}
	if o.Wide {
		if o.DeepBuffer {
			if o.MaskACK {
				return 7
			}
			return 3
		}
		return 1
	}
	return 0
}

type Stats struct {
	ScarceCopies                                                                                                                                                                                                uint64
	Rejoins                                                                                                                                                                                                     uint64
	RepairCopies                                                                                                                                                                                                uint64
	Sent, Received, Lost, Recovered, ACKs, ParityPackets, Retransmits, Duplicates, WireBytes, ParityBytes, RetryBytes, Delivered, ACKBytes, Batches, MaxQueue, MaxReorder, LateACKs, TimeoutAge, TimeoutRetries uint64
}
type Model struct {
	Cuts, Probes                 uint64
	MinRTT, RTT, Jitter          time.Duration
	Bandwidth, ForecastBps, Loss float64
	Window                       float64
	Group, ActiveFlows           int
}
type controller struct {
	floorTrack      floorTrack
	grouping        groupEvidence
	verifiedService verifiedService
	hy2             fusionClock
	startup         firstFlights
	hy2Stats        FusionStats
	smallAck        smallAckEvidence
	rescues         uint64
	sparseProbe     sparseProbe
	dual            dualClock
	cruise          cruise
	cal             calibration
	arrival         arrivalControl
	acquire         acquire
	rebound         rebound
	stride          stride
	hostBusy        bool
	envelope        envelope
	sweep           sweep
	probe           capacityProbe
	clock           deliveryClock
	delivery        deliveryModel
	meter           cohortMeter
	observe         func(RoundSample)
	path            recovery
	congestedSince  time.Duration
	conserve        bool
	peak            float64
	brakeUntil      time.Duration
	Model
	opt                               Options
	threshold                         float64
	next, epoch, lastCut              time.Duration
	epochBytes, epochLoss, epochCount int
	cut                               bool
	reorderBudget                     int
}

func newControl(o Options) controller {
	return controller{Model: Model{RTT: 80 * time.Millisecond, Window: 10, ActiveFlows: 2}, threshold: float64(o.flight()), opt: o}
}
func (c *controller) sample(r time.Duration) {
	if r <= 0 {
		return
	}
	if c.opt.Recovery {
		c.path.observe(r)
		if c.opt.DualClock && c.MinRTT > 0 && r-c.MinRTT <= max(2*time.Millisecond, c.MinRTT/15) {
			c.dual.early++
		}
	}
	if c.MinRTT == 0 {
		c.MinRTT = r
		c.RTT = r
		c.Jitter = r / 2
		return
	}
	if c.reorderBudget > 0 {
		c.reorderBudget--
	}
	if r > c.MinRTT+c.MinRTT/6 {
		c.reorderBudget = 128
	}
	if r < c.MinRTT {
		c.MinRTT = r
		c.resetFloorEvidence()
	}
	if c.opt.Fusion && !c.startup.done {
		c.fitFirstRTT(r)
	}
	if c.opt.ProbeSparse && c.opt.TrackLoss && r-c.MinRTT < max(4*time.Millisecond, c.MinRTT/10)*3/4 {
		c.path.nearSamples++
	}
	c.Jitter = (3*c.Jitter + (r - c.RTT).Abs()) / 4
	c.RTT = (7*c.RTT + r) / 8
}
func (c *controller) loss(now time.Duration) {
	c.epochLoss++
	if c.opt.Recovery && c.MinRTT > 0 && !c.conserve {
		c.path.drops++
		if c.path.drops == 1 && c.path.start == 0 {
			c.path.start = now
		}
		// No further expansion on a feedback outage. Still reduce on a timeout.
		if now-c.path.lastAck < max(c.rto(), 2*c.RTT) {
			return
		}
	}
	if c.cut && now-c.lastCut < c.RTT {
		return
	}
	c.cut = true
	if c.opt.ClockPacing {
		c.clock = deliveryClock{}
		c.probe = capacityProbe{}
		c.sweep = sweep{}
		c.arrival = arrivalControl{}
		c.dual = dualClock{}
		c.stride = stride{}
		c.envelope = envelope{}
	}
	prior := c.lastCut
	c.lastCut = now
	factor := 0.5
	// Reduce on every loss epoch. When queues are flat use a gentler
	// decrease and retain additive growth, never ignoring a loss signal.
	if c.opt.Forecast && c.MinRTT > 0 && c.RTT <= c.MinRTT+c.MinRTT/10 && c.epochLoss < 3 {
		factor = 0.65
	}
	if c.opt.Wide {
		// Remember only a recently demonstrated sending window. Repeated losses
		// lower this reference rather than always restoring an old maximum.
		// Single sparse loss on an established flat path. Back off less
		// than on a rising queue; another loss within two RTTs cancels it.
		if c.Window >= 128 && c.epochLoss == 1 && c.Loss < .002 && c.MinRTT > 0 && c.RTT-c.MinRTT < max(time.Millisecond, c.MinRTT/32) && now-prior >= 2*c.RTT && !c.conserve {
			factor = .82
		}
		c.peak = c.Window
	}
	c.threshold = max(2, c.Window*factor)
	c.Window = c.threshold
}
func (c *controller) ack(now time.Duration, size int) { c.ackCount(now, 1, size) }

// ackCount is called with a batch only for the explicitly opted-in deep
// recovery controller; other profiles retain one-packet updates.
func (c *controller) ackCount(now time.Duration, count, size int) {
	c.epochCount += count
	c.epochBytes += size
	if c.opt.Recovery && !c.conserve {
		c.advancePathCount(now, count)
	} else {
		queue := c.opt.Wide && c.Window >= 32 && c.MinRTT > 0 && c.RTT-c.MinRTT > max(2*time.Millisecond, c.MinRTT/20)
		if !queue {
			c.congestedSince = 0
		} else if c.congestedSince == 0 {
			c.congestedSince = now
		}
		if queue && now-c.congestedSince >= 2*time.Millisecond {
			if now >= c.brakeUntil {
				// Clamp in-flight bytes to the measured queue-free BDP. Do not
				// grow/cut repeatedly on ACKs from the same congested flight.
				c.peak = max(c.Window*.65, c.Window*float64(c.MinRTT)/float64(c.RTT))
				c.Window = max(2, c.peak)
				c.threshold = c.Window
				c.brakeUntil = now + c.RTT
			}
		} else if c.Window < c.threshold {
			c.Window++
		} else {
			step := 1.0
			if c.opt.Wide && !c.conserve && now >= c.brakeUntil && now-c.lastCut > c.RTT && c.Loss < .01 && c.Window >= 8 {
				// Recover toward a previous high over several clean RTTs. Above it,
				// allow only small probes while queue delay stays low.
				step = max(step, min(.08*c.Window, .24*(c.peak-c.Window)))
				if now-c.lastCut >= 4*c.RTT && c.Loss < .001 {
					step = max(step, .035*c.Window)
				}
			}
			c.Window += step / c.Window
		}
		c.Window = min(float64(c.opt.flight()), c.Window)
	}
	if now-c.epoch < max(10*time.Millisecond, c.RTT) {
		return
	}
	instant := float64(c.epochBytes) * 8 / (now - c.epoch).Seconds()
	if c.Bandwidth == 0 {
		c.Bandwidth = instant
	}
	c.Bandwidth = .75*c.Bandwidth + .25*instant
	pressure := c.MinRTT > 0 && c.RTT-c.MinRTT > max(8*time.Millisecond, c.MinRTT/5)
	slope := max(-.2, min(.2, (instant-c.Bandwidth)/max(c.Bandwidth, 1)))
	c.ForecastBps = c.Bandwidth * (1 + slope)
	if pressure {
		c.ForecastBps *= float64(c.MinRTT) / float64(c.RTT)
	}
	c.Loss = .75*c.Loss + .25*float64(c.epochLoss)/float64(c.epochCount+c.epochLoss)
	c.epoch = now
	c.epochBytes = 0
	c.epochCount = 0
	c.epochLoss = 0
	// FEC is for sparse loss only. Never add parity to a growing queue.
	c.Group = 0
	if !c.hostBusy && !c.conserve && c.opt.AdaptiveFEC && !pressure && c.Window >= 6 && c.Loss < .08 {
		switch {
		case c.Loss >= .015:
			c.Group = 16
		case c.Loss >= .004:
			c.Group = 32
		}
	}
	if c.conserve {
		c.ActiveFlows = 1
	} else if c.opt.DynamicFlows {
		target := int(math.Ceil(c.ForecastBps * c.RTT.Seconds() / (8 * Payload * 16)))
		if pressure || c.Loss > .035 {
			target = c.ActiveFlows - 1
		}
		c.ActiveFlows = max(1, min(8, max(c.ActiveFlows-1, min(target, c.ActiveFlows+1))))
	}
}

// Permit application instrumentation without changing the model.
func (s *Sender) PacingInterval() time.Duration { return s.control.spacing() }

func (c *controller) spacing() time.Duration {
	r := max(c.RTT, time.Millisecond)
	if c.opt.ClockPacing && c.clock.pace > 0 && !c.conserve && c.Window >= 128 {
		return max(time.Nanosecond, max(time.Duration(float64(time.Second)/c.clock.pace), time.Duration(float64(r)/(c.Window*1.04))))
	}
	// Pacing follows acknowledged credit. Forecast can smooth bursts but
	// never expands the actual flight window.
	gain := 1.05
	if c.Window < c.threshold {
		gain = 2
	} else if c.opt.Forecast && c.Bandwidth > 0 {
		gain = max(.9, min(1.15, c.ForecastBps/c.Bandwidth*1.05))
		if c.opt.TrackDelivery && !c.conserve && c.Window > 256 {
			gain = max(.96, min(1.065, gain))
		}
	}
	return max(time.Nanosecond, time.Duration(float64(r)/(gain*c.Window)))
}
func (c *controller) debit(now time.Duration, bytes int) {
	dt := max(time.Nanosecond, c.spacing()*time.Duration(bytes)/(Header+Payload))
	saved := time.Duration(3)
	credit := dt * saved
	// The Linux scheduler can wake well after a fractional millisecond deadline.
	// Retain a small fraction of the already-earned credit on flat, busy paths.
	// Default: never bank more than one extra GSO group.
	if c.opt.MaskACK && !c.conserve && c.Window >= 512 && c.MinRTT >= 40*time.Millisecond && c.RTT-c.MinRTT < c.MinRTT/5 && now-c.path.lastAck < c.RTT/2 {
		credit = max(credit, min(800*time.Microsecond, min(c.MinRTT/80, dt*MaxWideBatch)))
	}
	if cap := c.opt.SegmentGroup; cap > 0 && cap < MaxWideBatch {
		credit = min(credit, max(3*dt, dt*time.Duration(cap)/2))
	}
	// Preserve missed sub-millisecond timers for a bounded, active sender only.
	// At most two small groups, 1/64 of one RTT or 1.25 ms. Never carry
	// idle time or credit across a standing queue or a congestion cut.
	if c.opt.TimerCredit && c.opt.MaskACK && !c.conserve && !c.hostBusy && c.Window >= 1024 && c.MinRTT >= 40*time.Millisecond && c.RTT-c.MinRTT < c.MinRTT/8 && now-c.path.lastAck <= c.MinRTT/4 && c.Loss < .255 && now-c.lastCut > c.RTT && now-c.next < c.MinRTT/16 {
		segments := MaxWideBatch
		if c.opt.SegmentGroup > 0 {
			segments = min(segments, c.opt.SegmentGroup)
		}
		credit = max(credit, min(1250*time.Microsecond, c.MinRTT/64, dt*time.Duration(segments*2)))
	}
	if c.opt.EvenPacing {
		if n := c.train(dt); n > 0 {
			// Do not let delayed wakeups turn into an unbounded credit line.
			credit = min(credit, dt*time.Duration(max(n/2, 3)))
		}
	}
	c.next = max(c.next, now-credit) + dt
}
func (c *controller) rto() time.Duration {
	return min(3*time.Second, max(100*time.Millisecond, c.RTT+4*c.Jitter+10*time.Millisecond))
}
