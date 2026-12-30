// SPDX-License-Identifier: MIT
package dtls

// The reader still authenticates every record before handing it to the
// application. No caller retains slices into the shared UDP read buffer.
type appDelivery struct {
	buf [1400]byte
	n   int
}

func (c *Conn) newDelivery() *appDelivery {
	if b, ok := c.readCache.Get().(*appDelivery); ok {
		return b
	}
	return new(appDelivery)
}
func (c *Conn) freeDelivery(b *appDelivery) {
	clear(b.buf[:b.n])
	b.n = 0
	c.readCache.Put(b)
}
func (c *Conn) readDelivery(b *appDelivery, out []byte) (int, error) {
	defer c.freeDelivery(b)
	if len(out) < b.n {
		return 0, errBufferTooSmall
	}
	return copy(out, b.buf[:b.n]), nil
}
