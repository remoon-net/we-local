package tunnel

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
)

// PSKSize is the relationship preshared key length required by Noise.
const PSKSize = 32

const (
	controlTypePSK    = "psk"
	controlTypePSKAck = "psk_ack"
)

type pskMessage struct {
	PSK []byte `json:"psk,omitempty"`
	Err string `json:"err,omitempty"`
}

// GeneratePSK returns a random relationship preshared key.
func GeneratePSK() ([]byte, error) {
	psk := make([]byte, PSKSize)
	if _, err := rand.Read(psk); err != nil {
		return nil, fmt.Errorf("tunnel: generate psk: %w", err)
	}
	return psk, nil
}

// SendPSK sends a relationship PSK to the peer and waits until the peer
// acknowledges that it persisted the key. Use it on a first-pairing session
// (see HasPSK) and persist psk locally after it returns nil.
func (s *Session) SendPSK(ctx context.Context, psk []byte) error {
	if len(psk) != PSKSize {
		return fmt.Errorf("%w: got %d bytes, want %d", ErrPSK, len(psk), PSKSize)
	}
	s.pskSendMu.Lock()
	defer s.pskSendMu.Unlock()

	ack := make(chan error, 1)
	s.pskAckMu.Lock()
	s.pskAck = ack
	s.pskAckMu.Unlock()
	defer func() {
		s.pskAckMu.Lock()
		if s.pskAck == ack {
			s.pskAck = nil
		}
		s.pskAckMu.Unlock()
	}()

	payload, err := json.Marshal(pskMessage{PSK: psk})
	if err != nil {
		return fmt.Errorf("tunnel: encode psk: %w", err)
	}
	if err := s.SendControl(ctx, controlTypePSK, payload); err != nil {
		return err
	}
	select {
	case err := <-ack:
		return err
	case <-s.done:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RecvPSK waits for a PSK sent by the peer, passes it to store for persistence
// and acknowledges the sender only after store succeeds. A nil store accepts
// the key without persisting it.
func (s *Session) RecvPSK(ctx context.Context, store func(psk []byte) error) error {
	psk, err := s.nextPSK(ctx)
	if err != nil {
		return err
	}
	if store != nil {
		if err := store(psk); err != nil {
			_ = s.sendPSKAck(ctx, err)
			return err
		}
	}
	return s.sendPSKAck(ctx, nil)
}

func (s *Session) sendPSKAck(ctx context.Context, ackErr error) error {
	msg := pskMessage{}
	if ackErr != nil {
		msg.Err = ackErr.Error()
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("tunnel: encode psk ack: %w", err)
	}
	return s.SendControl(ctx, controlTypePSKAck, payload)
}

func (s *Session) nextPSK(ctx context.Context) ([]byte, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.pskQueueMu.Lock()
		if len(s.pskQueue) > 0 {
			psk := s.pskQueue[0]
			s.pskQueue[0] = nil
			s.pskQueue = s.pskQueue[1:]
			s.pskQueueMu.Unlock()
			return psk, nil
		}
		s.pskQueueMu.Unlock()
		select {
		case <-s.pskSignal:
		case <-s.done:
			return nil, io.ErrClosedPipe
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// handlePSKControl consumes PSK control messages so they never reach the
// generic control queue, where a concurrent direct-upgrade signal loop would
// read and drop them. It reports whether msg was handled.
func (s *Session) handlePSKControl(msg controlMessage) bool {
	switch msg.Type {
	case controlTypePSK:
		var body pskMessage
		if err := json.Unmarshal(msg.Payload, &body); err != nil || len(body.PSK) != PSKSize {
			go s.closeWithErr(fmt.Errorf("%w: bad psk message", errBadControl))
			return true
		}
		s.pskQueueMu.Lock()
		s.pskQueue = append(s.pskQueue, body.PSK)
		s.pskQueueMu.Unlock()
		select {
		case s.pskSignal <- struct{}{}:
		default:
		}
		return true
	case controlTypePSKAck:
		var body pskMessage
		if err := json.Unmarshal(msg.Payload, &body); err != nil {
			go s.closeWithErr(fmt.Errorf("%w: bad psk ack", errBadControl))
			return true
		}
		var ackErr error
		if body.Err != "" {
			ackErr = fmt.Errorf("%w: peer rejected: %s", ErrPSK, body.Err)
		}
		s.pskAckMu.Lock()
		ch := s.pskAck
		s.pskAck = nil
		s.pskAckMu.Unlock()
		if ch != nil {
			ch <- ackErr
		}
		return true
	default:
		return false
	}
}
