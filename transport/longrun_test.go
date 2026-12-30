package transport

import (
	"math"
	"testing"
	"time"
)

// Virtual time only. No network, secret, service or trusted time source.
// Exercise three different offsets through 72 hours of independent lease
// renewals, including CPU bursts crossing the top of the hour.
func TestVirtualPressureRenewals(t *testing.T) {
	for _, offset := range []int{5, 22, 43} {
		b := new(Budget)
		l := grant()
		l.Until = 65 * time.Second
		s, e := NewSession(b, l, 0, Client)
		if e != nil {
			t.Fatal(e)
		}
		p := Normal
		count := 0
		for sec := 0; sec < 72*3600; sec++ {
			now := time.Duration(sec) * time.Second
			minute := (sec/60 + offset) % 60
			cpu := 35.0
			if minute >= 50 && minute <= 53 || sec%113 == 0 {
				cpu = 97.9
			}
			if sec%601 == 0 {
				cpu = math.NaN()
			}
			p = Classify(cpu, p)
			if s.SetPressure(now, p) != nil {
				t.Fatal(sec)
			}
			if sec%30 == 0 {
				l.Revision++
				l.Until = now + 65*time.Second
				if s.Renew(now, l) != nil {
					t.Fatal(sec)
				}
				if p == Conserve {
					count++
				}
			}
		}
		if count == 0 || b.InUse() != reserve {
			t.Fatal(count)
		}
		if s.SetPressure(l.Until, Normal) != ErrExpired || b.InUse() != 0 {
			t.Fatal("lease survived expiry")
		}
	}
}
