package transport

import (
	"testing"
	"time"
)

func TestTargetedRetryIsOptional(t *testing.T) {
	opt := Clocked()
	opt.TargetRepair = true
	s := NewSender(opt, time.Minute)
	j := job{ring: true, capacity: 12000 * Payload, pos: 6000 * Payload, end: 12000 * Payload}
	o := outstanding{frame: Frame{Kind: Stream, Offset: 4000 * Payload}, retries: 2, owner: &j}
	if s.worthRepair(&o) {
		t.Fatal("premature")
	}
	o.retries++
	if !s.worthRepair(&o) {
		t.Fatal("repeated")
	}
	o.retries = 2
	j.base = 3800 * Payload
	if !s.worthRepair(&o) {
		t.Fatal("head")
	}
	o.retries = 1
	if s.worthRepair(&o) {
		t.Fatal("early")
	}
	j.pos = j.end
	j.final = true
	o.frame.Offset = 11999 * Payload
	if !s.worthRepair(&o) {
		t.Fatal("tail")
	}
	s.SetHostBusy(true)
	s.scheduleRepair(0, &o)
	if s.repairs != nil {
		t.Fatal("busy host")
	}
}
func TestRelaxedACKFlushed(t *testing.T) {
	opt := Clocked()
	opt.RelaxACK = true
	r := NewReceiver(opt, time.Minute)
	r.cadence = 96
	r.now = time.Millisecond
	r.schedule(123, false)
	if r.NextWake() != 3500*time.Microsecond {
		t.Fatal(r.NextWake())
	}
	r.schedule(133, true)
	if r.NextWake() != r.now {
		t.Fatal("urgent ACK delayed")
	}
}
