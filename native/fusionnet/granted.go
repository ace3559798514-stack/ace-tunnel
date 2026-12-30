package fusionnet

import (
	"crypto/sha256"
	"crypto/subtle"
	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
)

// AcceptGranted binds the authenticated UDP envelope to its exact grant.
// The normal authorizer still consumes the ticket only once per full group.
func (a *Acceptor) AcceptGranted(c *dtls.Conn, index int, expected [32]byte) error {
	if c == nil {
		return errPeer
	}
	r, e := readRequest(c, index)
	if e == nil {
		h := sha256.Sum256([]byte(r.ticket))
		if subtle.ConstantTimeCompare(expected[:], h[:]) != 1 {
			e = errPolicy
		} else {
			e = a.add(r)
		}
	}
	if e != nil {
		_ = c.Close()
	}
	return e
}
