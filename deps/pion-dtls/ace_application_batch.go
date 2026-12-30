// Experimental, bounded ACE lab batch adapter. MIT; existing Pion library
// performs every authenticated record operation and sequence-number check.
package dtls

import (
	"context"
	"errors"
	"fmt"
	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls/pkg/protocol"
	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls/pkg/protocol/recordlayer"
	"net"
)

// Views are private to the synchronous write lock. Clear payload references
// on every return. Only deadline/close state can persist across writes.
type applicationBatchViews struct {
	deadline  <-chan struct{}
	batchCtx  context.Context
	apps      [54]protocol.ApplicationData
	records   [54]recordlayer.RecordLayer
	datagrams [54][]byte
}

// Preserve the actual deadline error. Use a native cancelable context so
// the packet adapter can register a callback without spawning a watcher on
// every successful batch. The lifetime ends on expiry or connection close.
type batchWriteScope struct{ context.Context }

func (s batchWriteScope) Err() error {
	if s.Context.Err() == nil {
		return nil
	}
	return context.Cause(s.Context)
}

func (v *applicationBatchViews) scope(deadline context.Context, closed <-chan struct{}) context.Context {
	if v.batchCtx == nil || v.deadline != deadline.Done() {
		ctx, cancel := context.WithCancelCause(deadline)
		v.deadline, v.batchCtx = deadline.Done(), batchWriteScope{ctx}
		go func() {
			select {
			case <-closed:
				cancel(context.Canceled)
			case <-ctx.Done():
				cancel(nil)
			}
		}()
	}
	return v.batchCtx
}

func (v *applicationBatchViews) clear(n int) {
	clear(v.apps[:n])
	clear(v.records[:n])
	clear(v.datagrams[:n])
}

// WriteApplicationBatch sends at most 54 independent authenticated application
// records. Unlike Write in a loop, deadline context and locks cover the batch.
// The packet layer preserves one wire datagram per record. Any error is terminal
// for the caller's batch, which must not retry raw encrypted bytes.
func (c *Conn) WriteApplicationBatch(payloads [][]byte) error {
	if len(payloads) == 0 || len(payloads) > 54 {
		return fmt.Errorf("invalid application batch size")
	}
	if c.isConnectionClosed() {
		return ErrConnClosed
	}
	select {
	case <-c.writeDeadline.Done():
		return errDeadlineExceeded
	default:
	}
	if err := c.Handshake(); err != nil {
		return err
	}
	deadline := c.writeDeadline.Context()
	c.writeLock.Lock()
	defer c.writeLock.Unlock()
	if c.isConnectionClosed() {
		return ErrConnClosed
	}
	if deadline.Err() != nil {
		return errDeadlineExceeded
	}
	const stride = recordlayer.FixedHeaderSize + 1400
	if c.batchScratch == nil {
		c.batchScratch = make([]byte, 2*54*stride)
	}
	defer clear(c.batchScratch[:2*stride*len(payloads)])
	if c.batchViews == nil {
		c.batchViews = new(applicationBatchViews)
	}
	v := c.batchViews
	ctx := v.scope(deadline, c.closed.Done())
	defer v.clear(len(payloads))
	datagrams := v.datagrams[:len(payloads):len(payloads)]
	// Lay out independently sealed records back-to-back when the library
	// uses caller-provided storage. The plaintext workspaces stay separate
	// even for fallback cipher suites that might return a view of the input.
	offset := stride * len(payloads)
	start := offset
	packed := true
	var addr net.Addr
	err := func() error {
		c.lock.Lock()
		defer c.lock.Unlock()
		addr = c.rAddr
		epoch := c.state.getLocalEpoch()
		for i, data := range payloads {
			if len(data) == 0 || len(data) > c.maximumTransmissionUnit {
				return fmt.Errorf("invalid application record length")
			}
			if e := ctx.Err(); e != nil {
				return e
			}
			v.apps[i].Data = data
			v.records[i] = recordlayer.RecordLayer{Header: recordlayer.Header{Epoch: epoch, Version: protocol.Version1_2}, Content: &v.apps[i]}
			pkt := packet{record: &v.records[i], shouldWrapCID: len(c.state.remoteConnectionID) > 0, shouldEncrypt: true}
			p := i * stride
			out := c.batchScratch[offset : offset+stride : offset+stride]
			raw, e := c.processBufferedPacket(&pkt, c.batchScratch[p:p+stride:p+stride], out)
			if e != nil {
				return e
			}
			if len(raw) > c.maximumTransmissionUnit {
				return fmt.Errorf("encrypted record exceeds MTU")
			}
			if len(raw) == 0 || len(raw) > stride || &raw[0] != &out[0] {
				packed = false
				offset += stride
			} else {
				offset += len(raw)
			}
			datagrams[i] = raw[:len(raw):len(raw)]
		}
		return nil
	}()
	if err != nil {
		return err
	}
	if packed && len(payloads) > 1 {
		// Give the synchronous writer a bounded view of the batch, not scratch.
		datagrams[0] = c.batchScratch[start : start+len(datagrams[0]) : offset]
	}
	if writer, ok := c.nextConn.(interface {
		WriteBatchToContext(context.Context, [][]byte, net.Addr) error
	}); ok {
		err = writer.WriteBatchToContext(ctx, datagrams[:len(payloads)], addr)
	} else {
		for _, raw := range datagrams[:len(payloads)] {
			if _, err = c.nextConn.WriteToContext(ctx, raw, addr); err != nil {
				break
			}
		}
	}
	if errors.Is(err, context.Canceled) && c.isConnectionClosed() {
		return ErrConnClosed
	}
	if err != nil {
		return netError(err)
	}
	return nil
}
