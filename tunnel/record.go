package tunnel

import (
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
)

const (
	recordVersion   = 1
	recordHeaderLen = 10 // version(1) | kind(1) | nonce(8, BE)
	recordKeyLen    = 32
)

type recordKind byte

const (
	recordControl recordKind = 1
	recordData    recordKind = 2
)

func (k recordKind) index() (int, bool) {
	switch k {
	case recordControl:
		return 0, true
	case recordData:
		return 1, true
	default:
		return 0, false
	}
}

var (
	errBadRecord   = errors.New("tunnel: malformed record")
	errRecordReuse = errors.New("tunnel: record replay or reorder")
)

// recordCipher seals KCP packets and control messages for the relay carrier.
// Control and data records keep independent nonce counters.
type recordCipher struct {
	send, recv cipher.AEAD
	sendSeq    [2]uint64
	recvNext   [2]uint64
	mu         sync.Mutex
}

func newRecordCipher(binding []byte, initiator bool) (*recordCipher, error) {
	i2r, err := deriveKey(binding, "well-net3 record initiator-to-responder v1")
	if err != nil {
		return nil, err
	}
	r2i, err := deriveKey(binding, "well-net3 record responder-to-initiator v1")
	if err != nil {
		return nil, err
	}
	sendKey, recvKey := i2r, r2i
	if !initiator {
		sendKey, recvKey = r2i, i2r
	}
	sendAEAD, err := chacha20poly1305.New(sendKey)
	if err != nil {
		return nil, err
	}
	recvAEAD, err := chacha20poly1305.New(recvKey)
	if err != nil {
		return nil, err
	}
	return &recordCipher{send: sendAEAD, recv: recvAEAD}, nil
}

func deriveKey(secret []byte, info string) ([]byte, error) {
	key := make([]byte, recordKeyLen)
	if _, err := io.ReadFull(hkdf.New(sha256.New, secret, nil, []byte(info)), key); err != nil {
		return nil, err
	}
	return key, nil
}

func deriveConv(binding []byte) (uint32, error) {
	var b [4]byte
	if _, err := io.ReadFull(hkdf.New(sha256.New, binding, nil, []byte("well-net3 kcp conv v1")), b[:]); err != nil {
		return 0, err
	}
	conv := binary.BigEndian.Uint32(b[:])
	if conv == 0 {
		conv = 1
	}
	return conv, nil
}

func recordNonce(kind recordKind, seq uint64) []byte {
	var nonce [chacha20poly1305.NonceSize]byte
	nonce[0] = byte(kind)
	binary.BigEndian.PutUint64(nonce[4:], seq)
	return nonce[:]
}

func (c *recordCipher) seal(kind recordKind, plaintext []byte) ([]byte, error) {
	idx, ok := kind.index()
	if !ok {
		return nil, fmt.Errorf("%w: unknown kind %d", errBadRecord, kind)
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	seq := c.sendSeq[idx]
	c.sendSeq[idx]++

	header := make([]byte, recordHeaderLen)
	header[0] = recordVersion
	header[1] = byte(kind)
	binary.BigEndian.PutUint64(header[2:], seq)

	out := make([]byte, recordHeaderLen, recordHeaderLen+len(plaintext)+c.send.Overhead())
	copy(out, header)
	return c.send.Seal(out, recordNonce(kind, seq), plaintext, header), nil
}

func (c *recordCipher) open(frame []byte) (recordKind, []byte, error) {
	if len(frame) < recordHeaderLen+c.recv.Overhead() {
		return 0, nil, errBadRecord
	}
	if frame[0] != recordVersion {
		return 0, nil, fmt.Errorf("%w: version %d", errBadRecord, frame[0])
	}
	kind := recordKind(frame[1])
	idx, ok := kind.index()
	if !ok {
		return 0, nil, fmt.Errorf("%w: unknown kind %d", errBadRecord, kind)
	}
	seq := binary.BigEndian.Uint64(frame[2:recordHeaderLen])

	c.mu.Lock()
	defer c.mu.Unlock()

	// Nonces must strictly increase per kind so a malicious relay cannot replay
	// or reorder records inside the stream.
	if seq < c.recvNext[idx] {
		return 0, nil, errRecordReuse
	}
	plaintext, err := c.recv.Open(nil, recordNonce(kind, seq), frame[recordHeaderLen:], frame[:recordHeaderLen])
	if err != nil {
		return 0, nil, errBadRecord
	}
	c.recvNext[idx] = seq + 1
	return kind, plaintext, nil
}
