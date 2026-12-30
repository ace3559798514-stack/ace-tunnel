// Experimental ACE lab batch adapter. MIT; mirrors WriteToContext's deadline,
// cancellation, closed-state and serialization semantics once per bounded batch.
package netctx

import (
	"context"
	"fmt"
	"io"
	"net"
	"time"
)

func (p *packetConn) WriteBatchToContext(ctx context.Context, packets [][]byte, raddr net.Addr) error {
	if len(packets) == 0 || len(packets) > 54 {
		return fmt.Errorf("invalid packet batch size")
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	select {
	case <-p.closed:
		return ErrClosing
	default:
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	// Only cancellation needs to interrupt a blocked write. Wait for a
	// callback that has already started before restoring the socket or
	// releasing writeMu, so it cannot affect a subsequent batch.
	interrupted := make(chan struct{})
	var deadlineErr error
	stop := context.AfterFunc(ctx, func() {
		deadlineErr = p.nextConn.SetWriteDeadline(veryOld)
		close(interrupted)
	})
	var err error
	if writer, ok := p.nextConn.(interface {
		WriteBatchTo([][]byte, net.Addr) error
	}); ok {
		err = writer.WriteBatchTo(packets, raddr)
	} else {
		for _, b := range packets {
			if err = ctx.Err(); err != nil {
				break
			}
			var n int
			n, err = p.nextConn.WriteTo(b, raddr)
			if err != nil {
				break
			}
			if n != len(b) {
				err = io.ErrShortWrite
				break
			}
		}
	}
	if !stop() {
		<-interrupted
		if deadlineErr == nil {
			deadlineErr = p.nextConn.SetWriteDeadline(time.Time{})
		}
	}
	if err == nil {
		err = deadlineErr
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
