package tunnel

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

const (
	controlStreamMaxSize = 1 << 20
	controlKeepAlivePing = "_keepalive_ping"
	controlKeepAliveAck  = "_keepalive_ack"
)

var errBadControl = errors.New("tunnel: malformed control frame")

type controlMessage struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type relayControlFrame struct {
	Version int    `json:"v"`
	Record  string `json:"d"`
}

func encodeControl(typ string, payload []byte) ([]byte, error) {
	return json.Marshal(controlMessage{Type: typ, Payload: json.RawMessage(payload)})
}

func decodeControl(body []byte) (controlMessage, error) {
	var msg controlMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		return controlMessage{}, fmt.Errorf("%w: %v", errBadControl, err)
	}
	if msg.Type == "" {
		return controlMessage{}, errBadControl
	}
	return msg, nil
}

func decodeRelayControl(data []byte) ([]byte, error) {
	var outer relayControlFrame
	if err := json.Unmarshal(data, &outer); err != nil {
		return nil, fmt.Errorf("%w: %v", errBadControl, err)
	}
	if outer.Version != 1 || outer.Record == "" {
		return nil, errBadControl
	}
	record, err := base64.StdEncoding.DecodeString(outer.Record)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadControl, err)
	}
	return record, nil
}

// SendControl sends one control message: sealed over the relay before the
// direct switch (WS text frame when the carrier supports it), or over the
// smux control stream afterwards.
func (s *Session) SendControl(ctx context.Context, typ string, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Serialize encode/seal/write as one step so control record nonces are
	// written in strictly increasing order even with concurrent senders.
	s.controlSendMu.Lock()
	defer s.controlSendMu.Unlock()
	body, err := encodeControl(typ, payload)
	if err != nil {
		return err
	}
	if !s.RelayClosed() {
		rec, err := s.rec.seal(recordControl, body)
		if err != nil {
			return err
		}
		if text, ok := s.relay.(interface {
			WriteTextFrame(ctx context.Context, frame []byte) error
		}); ok {
			outer, err := json.Marshal(relayControlFrame{
				Version: 1,
				Record:  base64.StdEncoding.EncodeToString(rec),
			})
			if err != nil {
				return err
			}
			if err := text.WriteTextFrame(ctx, outer); err == nil {
				return nil
			}
		} else if err := s.relay.WriteFrame(ctx, rec); err == nil {
			return nil
		}
	}
	return s.writeControlStream(ctx, body)
}

// enqueueControl appends a control message without blocking the read loop, so
// a burst of signaling frames cannot stall KCP packet delivery.
func (s *Session) enqueueControl(msg controlMessage) {
	if s.handleKeepAliveControl(msg) {
		return
	}
	if s.handlePSKControl(msg) {
		return
	}
	s.controlQueueMu.Lock()
	s.controlQueue = append(s.controlQueue, msg)
	s.controlQueueMu.Unlock()
	select {
	case s.controlSignal <- struct{}{}:
	default:
	}
}

// RecvControl waits for one control message from either carrier.
func (s *Session) RecvControl(ctx context.Context) (string, []byte, error) {
	for {
		if err := ctx.Err(); err != nil {
			return "", nil, err
		}
		select {
		case <-s.done:
			return "", nil, io.ErrClosedPipe
		default:
		}
		s.controlQueueMu.Lock()
		if len(s.controlQueue) > 0 {
			msg := s.controlQueue[0]
			s.controlQueue[0] = controlMessage{}
			s.controlQueue = s.controlQueue[1:]
			s.controlQueueMu.Unlock()
			return msg.Type, []byte(msg.Payload), nil
		}
		s.controlQueueMu.Unlock()
		select {
		case <-s.controlSignal:
		case <-s.done:
			return "", nil, io.ErrClosedPipe
		case <-ctx.Done():
			return "", nil, ctx.Err()
		}
	}
}

func (s *Session) handleKeepAliveControl(msg controlMessage) bool {
	switch msg.Type {
	case controlKeepAlivePing:
		go s.sendKeepAliveAck()
		return true
	case controlKeepAliveAck:
		select {
		case s.keepAliveAck <- struct{}{}:
		default:
		}
		return true
	default:
		return false
	}
}

func (s *Session) sendKeepAliveAck() {
	body, err := encodeControl(controlKeepAliveAck, nil)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), controlStreamTimeout)
	defer cancel()
	_ = s.writeControlStream(ctx, body)
}

func (s *Session) keepAliveLoop(interval, timeout time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			if err := s.pingKeepAlive(timeout); err != nil {
				if !s.isClosing() {
					s.closeWithErr(err)
				}
				return
			}
		}
	}
}

func (s *Session) pingKeepAlive(timeout time.Duration) error {
	select {
	case <-s.keepAliveAck:
	default:
	}
	body, err := encodeControl(controlKeepAlivePing, nil)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := s.writeControlStream(ctx, body); err != nil {
		if s.isClosing() {
			return nil
		}
		return fmt.Errorf("tunnel: keepalive write: %w", err)
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-s.keepAliveAck:
		return nil
	case <-s.done:
		return nil
	case <-timer.C:
		return errors.New("tunnel: keepalive timeout")
	}
}

func (s *Session) writeControlStream(ctx context.Context, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.controlMu.Lock()
	defer s.controlMu.Unlock()
	if s.control == nil {
		return io.ErrClosedPipe
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = s.control.SetWriteDeadline(deadline)
	} else {
		_ = s.control.SetWriteDeadline(time.Time{})
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(body)))
	if _, err := s.control.Write(header[:]); err != nil {
		return err
	}
	_, err := s.control.Write(body)
	return err
}

func (s *Session) controlReadLoop() {
	defer close(s.controlDone)
	var header [4]byte
	for {
		if _, err := io.ReadFull(s.control, header[:]); err != nil {
			if !s.isClosing() {
				go s.closeWithErr(fmt.Errorf("tunnel: control stream: %w", err))
			}
			return
		}
		size := binary.BigEndian.Uint32(header[:])
		if size > controlStreamMaxSize {
			go s.closeWithErr(fmt.Errorf("%w: control frame too large", errBadControl))
			return
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(s.control, body); err != nil {
			if !s.isClosing() {
				go s.closeWithErr(fmt.Errorf("tunnel: control stream: %w", err))
			}
			return
		}
		msg, err := decodeControl(body)
		if err != nil {
			go s.closeWithErr(err)
			return
		}
		if s.isClosing() {
			return
		}
		s.enqueueControl(msg)
	}
}
