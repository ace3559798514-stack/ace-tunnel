package fusionnet

import (
	"context"
	"io"
	"net"
	"sync"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
	t "github.com/ace3559798514-stack/ace-tunnel/transport"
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
	output  [max(3, PathCount)]*observedLink
	pending [max(3, PathCount)]int
	waiting [max(3, PathCount)]time.Time
	until   [max(3, PathCount)]time.Time
}

type receiveQuality interface{ ReceiveBlocked(time.Time) bool }
type uploadQuality interface{ UploadBacklogged() bool }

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
		// Check pending opens and sustained socket writes. A datagram
		// sender can also build up a backlog with no receive gap.
		if now.Before(l.until[i]) || l.output[i].writeBacklogged(now) ||
			l.pending[i] > 0 && now.Sub(l.waiting[i]) >= 480*time.Millisecond {
			continue
		}
		if len(l.quality) == all {
			q := l.quality[i]
			if u, ok := q.(uploadQuality); (ok && u.UploadBacklogged()) || q.ReceiveBlocked(now) {
				continue
			}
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
	free    func()
	upload  uploadQuality
	writeMu sync.Mutex // one application write across all of its turns
	limited bool
}

// Preserve the default 32 KiB smux turn on a fast sender. After an actual
// slow write with queued bytes, yield every eight ordered records (including
// the 8-byte smux header). Recheck between turns even for one large Write.
// No application data is replayed and no timeout is changed.
func (s *streamLease) Write(p []byte) (int, error) {
	const short = 8*t.OrderedData - 8
	if s.upload == nil {
		return s.Conn.Write(p)
	}
	// Short concurrent writes must not slip in between chunks. Reads,
	// Close and all deadline setters continue directly to the connection.
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if len(p) <= short {
		return s.Conn.Write(p)
	}
	total := 0
	for len(p) > 0 {
		limit := copyChunk
		if s.limited {
			limit = short
		}
		size := min(len(p), limit)
		start := time.Now()
		n, err := s.Conn.Write(p[:size:size])
		total += n
		if err != nil {
			return total, err
		}
		if n != size {
			return total, io.ErrShortWrite
		}
		if size >= short {
			wait := time.Since(start)
			if wait >= 60*time.Millisecond && s.upload.UploadBacklogged() {
				s.limited = true
			} else if limit == short && wait < 8*time.Millisecond {
				s.limited = false
			}
		}
		p = p[n:]
	}
	return total, nil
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
