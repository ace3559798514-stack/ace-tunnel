// ACE v97. This optional envelope sits outside the existing authenticated
// DTLS channel. It does not replace server identity, admission, or TLS.
package fusionnet

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-transport/replaydetector"
)

const (
	PacketMask   = "ace-gcm-v1"
	envelopeSize = aes.BlockSize + 16
	maxPacket    = 1413
	maxRecords   = 54
	rotateShift  = 20 // at most 1,048,576 seals per directional key
	rotateAfter  = uint64(1) << rotateShift
	maxPackets   = uint64(1) << 24 // a new association is required before wrap
	maxRejects   = 1 << 16
)

var (
	invalidMask = errors.New("invalid ACE envelope")
	expiredMask = errors.New("ACE fresh session required")
)

type batchWriter interface {
	WriteBatchTo([][]byte, net.Addr) error
}

type keyedEpoch struct {
	epoch uint64
	gcm   cipher.AEAD
}
type packetKeys struct {
	header            cipher.Block
	seed              [32]byte
	session           [12]byte
	nonce             [12]byte
	meta              [16]byte
	current, previous keyedEpoch
}

// Each grant MUST be freshly generated for one connection by the manager,
// independent of the admission ticket. Bind keys to the lane, direction,
// profile and a new random writer ID even if a caller reopens the grant.
func keysFor(root []byte, lane int, direction byte) (packetKeys, error) {
	var k packetKeys
	material, err := hkdf.Key(sha256.New, root, nil, "ACE/v97/outer/v1"+string([]byte{byte(lane), direction}), 48)
	if err != nil {
		return k, err
	}
	defer clear(material)
	k.header, err = aes.NewCipher(material[:16])
	copy(k.seed[:], material[16:])
	return k, err
}

func (k *packetKeys) derive(salt [12]byte, epoch uint64) (keyedEpoch, error) {
	var b [20]byte
	copy(b[:12], salt[:])
	be.PutUint64(b[12:], epoch)
	sub, err := hkdf.Key(sha256.New, k.seed[:], b[:], "ACE/v97/packet/AES-128-GCM", 16)
	if err != nil {
		return keyedEpoch{}, err
	}
	defer clear(sub)
	block, err := aes.NewCipher(sub)
	if err != nil {
		return keyedEpoch{}, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return keyedEpoch{}, err
	}
	if aead.NonceSize() != 12 || aead.Overhead() != 16 {
		return keyedEpoch{}, invalidMask
	}
	return keyedEpoch{epoch, aead}, nil
}

type sendState struct {
	packetKeys
	next uint64
}
type recvState struct {
	packetKeys
	accepted replaydetector.CheckAccepter
	failures uint32
}

func (s *sendState) seal(buf, p []byte) ([]byte, error) {
	if len(p) == 0 || len(p) > maxPacket-envelopeSize || cap(buf) < len(p)+envelopeSize {
		return nil, io.ErrShortBuffer
	}
	if s.next >= maxPackets {
		return nil, expiredMask
	}
	seq := s.next
	s.next++ // reserve before Seal. Never refund a failed or unsent packet.
	epoch := seq >> rotateShift
	if s.current.gcm == nil || s.current.epoch != epoch {
		fresh, e := s.derive(s.session, epoch)
		if e != nil {
			return nil, e
		}
		s.current = fresh
	}
	copy(s.meta[:12], s.session[:])
	be.PutUint32(s.meta[12:], uint32(seq))
	be.PutUint64(s.nonce[4:], seq)
	head := buf[:aes.BlockSize]
	// One complete fixed-width metadata block, using a separate header key.
	// The resulting bytes are also authenticated as associated data.
	s.header.Encrypt(head, s.meta[:])
	body := s.current.gcm.Seal(buf[aes.BlockSize:aes.BlockSize], s.nonce[:], p, head)
	return buf[:aes.BlockSize+len(body)], nil
}

func (r *recvState) open(frame []byte) ([]byte, error) {
	if len(frame) <= envelopeSize || len(frame) > maxPacket {
		return nil, nil
	}
	head := frame[:aes.BlockSize]
	r.header.Decrypt(r.meta[:], head)
	sid := [12]byte(r.meta[:12])
	seq := uint64(be.Uint32(r.meta[12:]))
	if seq >= maxPackets {
		return nil, nil
	}
	epoch := seq >> rotateShift
	tok := r.accepted.CheckSeq(seq)
	if !tok.Passed() {
		return nil, nil
	}
	key := r.current
	switch {
	case key.gcm == nil:
		if epoch != 0 {
			return nil, nil
		}
		fresh, e := r.derive(sid, 0)
		if e != nil {
			return nil, e
		}
		key = fresh
	case sid != r.session:
		return nil, nil
	case epoch == key.epoch:
	case epoch == key.epoch+1:
		fresh, e := r.derive(sid, epoch)
		if e != nil {
			return nil, e
		}
		key = fresh
	case r.previous.gcm != nil && epoch == r.previous.epoch:
		key = r.previous
	default:
		return nil, nil
	}
	be.PutUint64(r.nonce[4:], seq)
	body := frame[aes.BlockSize:]
	plain, err := key.gcm.Open(body[:0], r.nonce[:], body, head)
	if err != nil {
		r.failures++
		if r.failures >= maxRejects {
			return nil, expiredMask
		}
		return nil, nil
	}
	// No header, peer generation or replay state is accepted before Open.
	r.accepted.Accept(tok)
	if r.current.gcm == nil || key.epoch > r.current.epoch {
		r.session = sid
		r.previous, r.current = r.current, key
	}
	return plain, nil
}

// Separate locks permit simultaneous reads and writes. Single writes,
// retransmits and packed sends all reserve from one non-copyable writer.
type maskedPackets struct {
	net.PacketConn
	send, recv sync.Mutex
	tx         sendState
	rx         recvState
	one        [maxPacket]byte
	buf        [maxPacket + 1]byte
	frames     [maxRecords][]byte
	arena      []byte
}

func MaskPackets(c net.PacketConn, key string, lane int, server bool) (net.PacketConn, error) {
	if c == nil || lane < 0 || lane >= PathCount || !ticketForm.MatchString(key) {
		return nil, invalidMask
	}
	mat, err := base64.RawURLEncoding.Strict().DecodeString(key)
	if err != nil || len(mat) != 32 {
		return nil, invalidMask
	}
	defer clear(mat)
	var send byte
	if server {
		send = 1
	}
	m := &maskedPackets{PacketConn: c}
	if m.tx.packetKeys, err = keysFor(mat, lane, send); err != nil {
		return nil, err
	}
	if m.rx.packetKeys, err = keysFor(mat, lane, 1-send); err != nil {
		return nil, err
	}
	if _, err = rand.Read(m.tx.session[:]); err != nil {
		return nil, err
	}
	window, ok := replaydetector.New(2048, maxPackets-1).(replaydetector.CheckAccepter)
	if !ok {
		return nil, invalidMask
	}
	m.rx.accepted = window
	ConfigurePacketBuffers(c)
	return m, nil
}

func (c *maskedPackets) ReadFrom(b []byte) (int, net.Addr, error) {
	c.recv.Lock()
	defer c.recv.Unlock()
	for {
		n, addr, err := c.PacketConn.ReadFrom(c.buf[:])
		if err != nil {
			return 0, addr, err
		}
		plain, err := c.rx.open(c.buf[:n])
		if err != nil {
			return 0, addr, err
		}
		if len(plain) == 0 {
			continue
		}
		if len(b) < len(plain) {
			return 0, addr, io.ErrShortBuffer
		}
		return copy(b, plain), addr, nil
	}
}
func (c *maskedPackets) write(b []byte, a net.Addr) (int, error) {
	wire, err := c.tx.seal(c.one[:0], b)
	if err != nil {
		return 0, err
	}
	n, err := c.PacketConn.WriteTo(wire, a)
	if err != nil {
		return 0, err
	}
	if n != len(wire) {
		return 0, io.ErrShortWrite
	}
	return len(b), nil
}
func (c *maskedPackets) WriteTo(b []byte, a net.Addr) (int, error) {
	c.send.Lock()
	defer c.send.Unlock()
	return c.write(b, a)
}
func (c *maskedPackets) WriteBatchTo(p [][]byte, a net.Addr) error {
	if len(p) == 0 || len(p) > maxRecords {
		return io.ErrShortWrite
	}
	for _, b := range p {
		if len(b) == 0 || len(b) > maxPacket-envelopeSize {
			return io.ErrShortWrite
		}
	}
	c.send.Lock()
	defer c.send.Unlock()
	if c.tx.next+uint64(len(p)) > maxPackets {
		return expiredMask
	}
	sink, ok := c.PacketConn.(batchWriter)
	if !ok {
		for _, b := range p {
			if _, err := c.write(b, a); err != nil {
				return err
			}
		}
		return nil
	}
	if c.arena == nil {
		c.arena = make([]byte, maxPacket*maxRecords)
	}
	used := 0
	for i, b := range p {
		wire, err := c.tx.seal(c.arena[used:used], b)
		if err != nil {
			return err
		}
		c.frames[i] = wire[:len(wire):len(wire)]
		used += len(wire)
	}
	c.frames[0] = c.arena[:len(c.frames[0]):used]
	return sink.WriteBatchTo(c.frames[:len(p)], a)
}

func WithPacketMask(open OpenSocket, ticket, key string) (OpenSocket, error) {
	if open == nil || !ticketForm.MatchString(ticket) || !ticketForm.MatchString(key) || ticket == key {
		return nil, invalidMask
	}
	rawKey, err := base64.RawURLEncoding.Strict().DecodeString(key)
	if err != nil || len(rawKey) != 32 {
		return nil, invalidMask
	}
	clear(rawKey)
	return func(a *net.UDPAddr) (net.PacketConn, error) {
		if a == nil || a.Port < FirstPort || a.Port >= FirstPort+PathCount {
			return nil, invalidMask
		}
		raw, err := open(a)
		if err != nil {
			return nil, err
		}
		pc, err := MaskPackets(raw, key, a.Port-FirstPort, false)
		if err != nil && raw != nil {
			_ = raw.Close()
		}
		return pc, err
	}, nil
}
