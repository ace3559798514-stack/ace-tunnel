package fusion

import (
	t "github.com/ace3559798514-stack/ace-tunnel/transport"
	"bytes"
	"testing"
	"time"
)

func TestSmallFrameQueueDoesNotWaitOrReorder(tb *testing.T) {
	for _, sizes := range [][]int{{8}, {8, 15, 8, 16, 300}, {8, useful, 3, 4}, {8, 8, quantum * useful, 2}, {useful - 1, 2, 1, 4}, {1, 4, useful - 5, 17, 5}} {
		q := make(chan *chunk, 12)
		var want, got []byte
		for i, n := range sizes {
			a := &chunk{n: n}
			copy(a.data[:], bytes.Repeat([]byte{byte(i + 1)}, n))
			q <- a
			want = append(want, a.data[:n]...)
		}
		var head *chunk
		records := 0
		for head != nil || len(q) > 0 {
			if head == nil {
				head = <-q
			}
			next := coalesceReady(head, 0, q)
			got = append(got, head.data[:head.n]...)
			records += (head.n + useful - 1) / useful
			head = next
		}
		if !bytes.Equal(want, got) {
			tb.Fatalf("order/length %v", sizes)
		}
		if len(want) <= useful && records != 1 {
			tb.Fatalf("tiny writes used %d records", records)
		}
	}
}
func TestSmallFrameQueueHandlesPartialHead(tb *testing.T) {
	q := make(chan *chunk, 1)
	x := &chunk{n: quantum*useful - 1}
	y := &chunk{n: 64}
	q <- y
	if ahead := coalesceReady(x, x.n-1, q); ahead != y || x.n != quantum*useful-1 {
		tb.Fatal("overran head")
	}
}
func TestSmallWindowBoundedBacklog(tb *testing.T) {
	for _, tt := range []struct {
		k          int
		win        float64
		ms, budget int
	}{
		{1, 2, 70, 6}, {3, 2, 70, 6}, {1, 10, 0, 50}, {1, 64, 75, 99}, {2, 512, 72, 793}, {3, 4096, 70, 5376},
	} {
		m := t.Model{MinRTT: time.Duration(tt.ms) * time.Millisecond, Window: tt.win}
		if v := queueBudget(tt.k, m); v != tt.budget {
			tb.Errorf("budget=%d case=%+v", v, tt)
		}
	}
}
