package fusionnet

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
	t "github.com/ace3559798514-stack/ace-tunnel/transport"
	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	"github.com/sagernet/smux"
)

// One ticket, quota, authorization lifetime and flow limit for all paths.
// Pin an application flow for life: a gap on one lane cannot block unrelated
// streams on another. No inspection of the application payload is required.
type laneLoad struct {
	mu      sync.Mutex
	active  [max(3, PathCount)]int
	packets [max(3, PathCount)]int
	peak    int
	report  func(int)
	quality []receiveQuality
	pending [max(3, PathCount)]int
	waiting [max(3, PathCount)]time.Time
	until   [max(3, PathCount)]time.Time
}

type receiveQuality interface{ ReceiveBlocked(time.Time) bool }

// Only a new flow is steered. Never replay application data, issue a probe or
// switch the established route. Keep normal load balancing if every path lags.
func (l *laneLoad) choose(limit, all int, now time.Time) int {
	return l.least(limit, all, now, l.active)
}

func (l *laneLoad) least(limit, all int, now time.Time, load [max(3, PathCount)]int) int {
	best, healthy := -1, -1
	for i := 0; i < all; i++ {
		if i < limit && (best < 0 || load[i] < load[best]) {
			best = i
		}
		if i >= limit && healthy >= 0 {
			break
		}
		// A pending stream open is measurable on both transports. Only the
		// additional datagram receive-gap hint needs a fusion receiver.
		if now.Before(l.until[i]) ||
			l.pending[i] > 0 && now.Sub(l.waiting[i]) >= 480*time.Millisecond ||
			len(l.quality) == all && l.quality[i].ReceiveBlocked(now) {
			continue
		}
		if healthy < 0 || load[i] < load[healthy] {
			healthy = i
		}
	}
	if healthy >= 0 {
		return healthy
	}
	return best
}

func (l *laneLoad) opening(i int, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending[i] == 0 {
		l.waiting[i] = now
	}
	l.pending[i]++
}

func (l *laneLoad) opened(i int, start time.Time, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.pending[i]--
	if now.Sub(start) >= 480*time.Millisecond {
		l.until[i] = now.Add(2 * time.Second)
	} else if ok {
		l.waiting[i], l.until[i] = now, time.Time{}
	}
}

func (l *laneLoad) acquire(paths int, control bool) (int, func()) {
	if paths <= 1 && (control || l.report == nil) {
		return 0, func() {}
	}
	l.mu.Lock()
	if control {
		// Keep each datagram association pinned, but do not put every DNS
		// query behind a bulk stream on the first mux. It consumes no TCP
		// reservation and must not raise future application demand.
		load := l.active
		for i := 0; i < paths; i++ {
			load[i] += l.packets[i]
		}
		lane := l.least(paths, paths, time.Now(), load)
		l.packets[lane]++
		l.mu.Unlock()
		return lane, sync.OnceFunc(func() { l.mu.Lock(); l.packets[lane]--; l.mu.Unlock() })
	}
	count := l.active[0] + l.active[1] + l.active[2]
	all := paths
	if paths <= 3 && count < 4 && l.active[2] == 0 {
		paths = min(2, paths)
	}
	lane := l.choose(paths, all, time.Now())
	l.active[lane]++
	if l.report != nil && count+1 > l.peak {
		l.peak = count + 1
		l.report(l.peak)
	}
	l.mu.Unlock()
	return lane, sync.OnceFunc(func() { l.mu.Lock(); l.active[lane]--; l.mu.Unlock() })
}

type streamLease struct {
	net.Conn
	free func()
}

func (s *streamLease) Close() error { defer s.free(); return s.Conn.Close() }
func groupConfig(n int) *smux.Config {
	cfg := config()
	if n > 1 {
		cfg.MaxReceiveBuffer = (12 << 20) / n
		cfg.MaxStreamBuffer = min(cfg.MaxReceiveBuffer, 4<<20)
	}
	return cfg
}

func groupLinks(ctx context.Context, paths []*dtls.Conn, h fusion.Hooks) ([]*fusion.Link, error) {
	if !independentFlows || len(paths) == 1 {
		l, e := fusion.New(ctx, paths, h)
		if e != nil {
			return nil, e
		}
		return []*fusion.Link{l}, nil
	}
	var links []*fusion.Link
	var plan t.DownloadPlan
	var mu sync.Mutex
	for i, c := range paths {
		nested := h
		if h.Startup != nil {
			nested.Startup = func(_ int, b []byte) (bool, error) { return h.Startup(i, b) }
		}
		// CPUTime describes the whole process and cannot be attributed to one
		// of several simultaneous schedulers. Keep the shared load guard instead.
		nested.CPUTime = nil
		nested.StreamLimit = 3
		if i == 2 {
			nested.StreamLimit = 2
		}
		if len(paths) > 3 {
			nested.StreamLimit = 1
			nested.SlotBlocks = 34
			nested.Plan = nil
		}
		if h.Plan != nil && len(paths) <= 3 {
			nested.Plan = func(v t.DownloadPlan) { mu.Lock(); defer mu.Unlock(); plan[i] = v[0]; h.Plan(plan) }
		}
		l, e := fusion.New(ctx, []*dtls.Conn{c}, nested)
		if e != nil {
			for _, peer := range links {
				_ = peer.Close()
			}
			return nil, e
		}
		links = append(links, l)
	}
	return links, nil
}
