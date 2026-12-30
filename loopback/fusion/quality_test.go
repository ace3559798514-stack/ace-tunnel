package fusion

import (
	t "github.com/ace3559798514-stack/ace-tunnel/transport"
	"testing"
	"time"
)

func TestReceiveBlockedOnlyForActualGaps(test *testing.T) {
	l := &Link{start: time.Now()}
	future := l.start.Add(time.Second)
	if l.ReceiveBlocked(future) {
		test.Fatal("idle")
	}
	body := make([]byte, t.Payload)
	be.PutUint16(body[8:], 1)
	be.PutUint64(body, 1)
	if wake, e := l.queue.put(body); e != nil || wake {
		test.Fatal("gap fixture")
	}
	if l.ReceiveBlocked(time.Now()) || !l.ReceiveBlocked(future) {
		test.Fatal("gap age")
	}
	be.PutUint64(body, 0)
	if wake, e := l.queue.put(body); e != nil || !wake {
		test.Fatal("recovery fixture")
	}
	if l.ReceiveBlocked(future) {
		test.Fatal("slow reader is not loss")
	}
	n, pos := l.queue.readInto(make([]byte, 3))
	if n != 2 || pos != 2 || l.ReceiveBlocked(future) {
		test.Fatal("empty queue still penalized")
	}
	l.gapSince.Store(int64(time.Millisecond))
	if !l.ReceiveBlocked(future) {
		test.Fatal("component gap")
	}
	l.gapSince.Store(0)
	if l.ReceiveBlocked(future) {
		test.Fatal("recovered")
	}
}
