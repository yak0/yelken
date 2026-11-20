package relay

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"math/big"
	"sync/atomic"
	"time"
)

// How two nodes come to trust each other and keep the relay private.
//
// The control connection is TLS 1.3 with a throwaway self-signed
// certificate, so there is no certificate to issue, distribute or rotate.
// That alone would let anyone sit in the middle. So after the handshake each
// side proves it holds the cluster secret, by sending an HMAC, keyed with
// the secret, of a value that TLS derives from this particular session and
// that both ends can compute but nobody else can (RFC 5705 keying material).
// Someone in the middle has a different session on each leg, hence a
// different value on each, and cannot forge the HMAC without the secret.
//
// The key for the UDP media datagrams is derived from the same TLS session,
// so it is fresh for every connection and never crosses the wire.

const (
	labelAuth  = "yelken relay auth"
	labelMedia = "yelken relay media"
)

// selfSigned makes the certificate a relay server presents. Nothing checks
// its contents; it exists only because TLS needs one.
func selfSigned() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(100 * 365 * 24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

// proof is what a side sends to show it knows the secret. The role keeps
// one side's proof from being reflected back as the other's.
func proof(secret, role string, conn *tls.Conn) ([]byte, error) {
	state := conn.ConnectionState()
	binding, err := state.ExportKeyingMaterial(labelAuth, nil, 32)
	if err != nil {
		return nil, err
	}
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(role))
	h.Write(binding)
	return h.Sum(nil), nil
}

func checkProof(got []byte, secret, role string, conn *tls.Conn) bool {
	want, err := proof(secret, role, conn)
	return err == nil && hmac.Equal(got, want)
}

// sealer encrypts and authenticates the datagrams of one relay session with
// AES-256-GCM. Each direction has its own nonce space.
type sealer struct {
	aead   cipher.AEAD
	out    byte // direction byte for datagrams this side sends
	in     byte
	number atomic.Uint64
	seen   replayWindow // of the peer's datagram numbers; touched only by the datagram reader
}

// replayWindow remembers which of the last 1024 datagram numbers have
// arrived, so that a datagram recorded off the wire and sent again is
// refused. Without it a replayed media packet from long ago could convince
// the receiver that the stream had jumped ahead, and a replayed NACK could be
// used to make a node send bursts of media at will.
type replayWindow struct {
	max  uint64
	bits [replaySize / 64]uint64
}

const replaySize = 1024

// accept reports whether a number is new, and records it.
func (w *replayWindow) accept(n uint64) bool {
	switch {
	case n == 0:
		return false
	case n > w.max:
		span := min(n-w.max, replaySize)
		for i := uint64(0); i < span; i++ {
			k := (n - i) % replaySize
			w.bits[k/64] &^= 1 << (k % 64)
		}
		w.max = n
	case w.max-n >= replaySize:
		return false
	}
	k := n % replaySize
	if w.bits[k/64]&(1<<(k%64)) != 0 {
		return false
	}
	w.bits[k/64] |= 1 << (k % 64)
	return true
}

const (
	dirDown byte = 0 // upstream to downstream: media
	dirUp   byte = 1 // downstream to upstream: hello, nack

	// A sealed datagram is type(1) session(8) number(8) ciphertext tag(16).
	sealedPrefix = dgPrefix + 8
	sealOverhead = sealedPrefix + 16
)

func newSealer(conn *tls.Conn, downstream bool) (*sealer, error) {
	state := conn.ConnectionState()
	key, err := state.ExportKeyingMaterial(labelMedia, nil, 32)
	if err != nil {
		return nil, err
	}
	return sealerFor(key, downstream)
}

func sealerFor(key []byte, downstream bool) (*sealer, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	s := &sealer{aead: aead, out: dirDown, in: dirUp}
	if downstream {
		s.out, s.in = dirUp, dirDown
	}
	return s, nil
}

func nonce(dir byte, number uint64) [12]byte {
	var n [12]byte
	n[0] = dir
	binary.BigEndian.PutUint64(n[4:], number)
	return n
}

// seal encrypts in place. b must hold sealedPrefix bytes of header space
// followed by the plaintext, with 16 bytes of spare capacity for the tag.
// The type and session at the front of b are authenticated but stay
// readable, since the receiver needs them to find the key.
func (s *sealer) seal(b []byte) []byte {
	number := s.number.Add(1)
	binary.BigEndian.PutUint64(b[dgPrefix:], number)
	n := nonce(s.out, number)
	return s.aead.Seal(b[:sealedPrefix], n[:], b[sealedPrefix:], b[:dgPrefix])
}

var (
	errSeal   = errors.New("relay: datagram failed authentication")
	errReplay = errors.New("relay: datagram already seen")
)

// open decrypts in place the part of a datagram that follows the type and
// session, and returns the plaintext and the sender's datagram number.
func (s *sealer) open(typ byte, session uint64, body []byte) ([]byte, uint64, error) {
	if len(body) < 8+16 {
		return nil, 0, errSeal
	}
	var aad [dgPrefix]byte
	putPrefix(aad[:], typ, session)
	number := binary.BigEndian.Uint64(body)
	n := nonce(s.in, number)
	plain, err := s.aead.Open(body[8:8], n[:], body[8:], aad[:])
	if err != nil {
		return nil, 0, errSeal
	}
	if !s.seen.accept(number) {
		return nil, 0, errReplay
	}
	return plain, number, nil
}
