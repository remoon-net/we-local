package tunnel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"
	"github.com/xtaci/smux"

	"remoon.net/we-local/carrier"
)

// Session is one established friend tunnel: Noise handshake, KCP, and (from
// T4 on) a smux multiplexer on top.
type Session struct {
	id            string
	transportMode uint8
	initiator     bool
	pskActive     bool

	relay carrier.Carrier
	rec   *recordCipher

	kcp       *kcp.KCP
	kcpMu     sync.Mutex
	closedKCP bool
	out       chan []byte
	recv      *messageQueue

	conn *kcpConn

	resMu          sync.Mutex
	mux            *smux.Session
	control        net.Conn
	controlMu      sync.Mutex
	controlSendMu  sync.Mutex
	controlQueueMu sync.Mutex
	controlQueue   []controlMessage
	controlSignal  chan struct{}
	controlLoop    bool
	controlDone    chan struct{}
	keepAliveAck   chan struct{}

	pskSendMu  sync.Mutex
	pskAckMu   sync.Mutex
	pskAck     chan error
	pskQueueMu sync.Mutex
	pskQueue   [][]byte
	pskSignal  chan struct{}

	streamsMu sync.Mutex
	streams   map[net.Conn]struct{}

	carrierMu       sync.Mutex
	direct          carrier.Carrier
	preferDirect    bool
	relayClosed     bool
	requireDirect   bool
	directReady     chan struct{}
	directOnceReady sync.Once

	directFirst chan struct{}
	directOnce  sync.Once

	idleTimeout time.Duration
	activityCh  chan struct{}

	done      chan struct{}
	closing   atomic.Bool
	closeOnce sync.Once
	errMu     sync.Mutex
	err       error
}

// Dial performs the initiator handshake and opens a tunnel session.
func Dial(ctx context.Context, c carrier.Carrier, cfg DialConfig) (*Session, error) {
	res, err := dialHandshake(ctx, c, cfg)
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	return newSession(true, res, c, cfg.Session)
}

// Accept performs the responder handshake and opens a tunnel session.
func Accept(ctx context.Context, c carrier.Carrier, cfg AcceptConfig) (*Session, error) {
	res, err := acceptHandshake(ctx, c, cfg)
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	return newSession(false, res, c, cfg.Session)
}

func newSession(initiator bool, res handshakeResult, relay carrier.Carrier, sessionCfg SessionConfig) (*Session, error) {
	rec, err := newRecordCipher(res.binding, initiator)
	if err != nil {
		_ = relay.Close()
		return nil, err
	}
	conv, err := deriveConv(res.binding)
	if err != nil {
		_ = relay.Close()
		return nil, err
	}

	cfg := sessionCfg.withDefaults()
	s := &Session{
		id:            res.id,
		transportMode: res.transportMode,
		initiator:     initiator,
		pskActive:     res.pskActive,
		relay:         relay,
		rec:           rec,
		out:           make(chan []byte, 256),
		recv:          newMessageQueue(),
		controlSignal: make(chan struct{}, 1),
		controlDone:   make(chan struct{}),
		keepAliveAck:  make(chan struct{}, 1),
		pskSignal:     make(chan struct{}, 1),
		streams:       make(map[net.Conn]struct{}),
		directFirst:   make(chan struct{}),
		directReady:   make(chan struct{}),
		idleTimeout:   cfg.IdleTimeout,
		activityCh:    make(chan struct{}, 1),
		done:          make(chan struct{}),
	}
	s.kcp = kcp.NewKCP(conv, s.output)
	s.kcp.SetMtu(kcpMTU)
	s.kcp.WndSize(kcpWindow, kcpWindow)
	s.kcp.NoDelay(0, 40, 0, 0)
	s.conn = &kcpConn{sess: s}

	go s.writeLoop()
	go s.relayReadLoop()
	go s.updateLoop()

	mux, err := newMux(s.conn, initiator)
	if err != nil {
		s.closeWithErr(err)
		return nil, err
	}
	s.resMu.Lock()
	s.mux = mux
	s.resMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), controlStreamTimeout)
	defer cancel()
	var control net.Conn
	if initiator {
		control, err = openStream(ctx, mux)
	} else {
		control, err = acceptStream(ctx, mux)
	}
	if err != nil {
		s.closeWithErr(err)
		return nil, err
	}
	s.resMu.Lock()
	if s.closing.Load() {
		s.resMu.Unlock()
		close(s.controlDone)
		_ = control.Close()
		return nil, s.errOr(io.ErrClosedPipe)
	}
	s.control = control
	s.controlLoop = true
	s.resMu.Unlock()
	go s.controlReadLoop()
	go s.keepAliveLoop(cfg.KeepAliveInterval, cfg.KeepAliveTimeout)
	if cfg.IdleTimeout > 0 {
		go s.idleLoop(cfg.IdleTimeout)
	}
	return s, nil
}

func (s *Session) errOr(fallback error) error {
	if err := s.Err(); err != nil {
		return err
	}
	return fallback
}

// waitApplicationStream blocks application streams until a direct carrier is
// active when RequireDirect was called. Tunnel-internal traffic (smux control
// stream and keepalives) is not gated.
func (s *Session) waitApplicationStream(ctx context.Context) error {
	s.carrierMu.Lock()
	require := s.requireDirect
	ready := s.direct != nil && s.preferDirect
	s.carrierMu.Unlock()
	if !require || ready {
		return nil
	}
	select {
	case <-s.directReady:
		return nil
	case <-s.done:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	}
}

// OpenStream opens a smux data stream.
func (s *Session) OpenStream(ctx context.Context) (net.Conn, error) {
	if err := s.waitApplicationStream(ctx); err != nil {
		return nil, err
	}
	select {
	case <-s.done:
		return nil, io.ErrClosedPipe
	default:
	}
	s.resMu.Lock()
	mux := s.mux
	s.resMu.Unlock()
	if mux == nil {
		return nil, io.ErrClosedPipe
	}
	c, err := openStream(ctx, mux)
	if err != nil {
		return nil, err
	}
	s.touch()
	return s.trackStream(c), nil
}

// AcceptStream accepts a smux data stream.
func (s *Session) AcceptStream(ctx context.Context) (net.Conn, error) {
	if err := s.waitApplicationStream(ctx); err != nil {
		return nil, err
	}
	select {
	case <-s.done:
		return nil, io.ErrClosedPipe
	default:
	}
	s.resMu.Lock()
	mux := s.mux
	s.resMu.Unlock()
	if mux == nil {
		return nil, io.ErrClosedPipe
	}
	c, err := acceptStream(ctx, mux)
	if err != nil {
		return nil, err
	}
	s.touch()
	return s.trackStream(c), nil
}

func (s *Session) trackStream(c net.Conn) net.Conn {
	t := &trackedStream{Conn: c, sess: s}
	s.streamsMu.Lock()
	s.streams[t] = struct{}{}
	s.streamsMu.Unlock()
	return t
}

func (s *Session) untrackStream(c net.Conn) {
	s.streamsMu.Lock()
	delete(s.streams, c)
	s.streamsMu.Unlock()
}

type trackedStream struct {
	net.Conn
	sess      *Session
	closeOnce sync.Once
}

func (t *trackedStream) Read(p []byte) (int, error) {
	n, err := t.Conn.Read(p)
	if n > 0 {
		t.sess.touch()
	}
	return n, err
}

func (t *trackedStream) Write(p []byte) (int, error) {
	n, err := t.Conn.Write(p)
	if n > 0 {
		t.sess.touch()
	}
	return n, err
}

func (t *trackedStream) Close() error {
	t.closeOnce.Do(func() { t.sess.untrackStream(t) })
	return t.Conn.Close()
}

func (t *trackedStream) CloseWrite() error {
	if cw, ok := t.Conn.(interface{ CloseWrite() error }); ok {
		err := cw.CloseWrite()
		if err == nil {
			t.sess.touch()
		}
		return err
	}
	return errors.New("tunnel: stream does not support half-close")
}

func (s *Session) touch() {
	if s.idleTimeout <= 0 {
		return
	}
	select {
	case s.activityCh <- struct{}{}:
	default:
	}
}

func (s *Session) idleLoop(timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-s.activityCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(timeout)
		case <-timer.C:
			s.closeWithErr(ErrIdleTimeout)
			return
		}
	}
}

// ID is the session identifier shared by both sides.
func (s *Session) ID() string { return s.id }

// TransportMode reports the transport capabilities advertised by the responder.
func (s *Session) TransportMode() uint8 { return s.transportMode }

// HasPSK reports whether the handshake authenticated the peer with a
// relationship PSK. It is false on a first-pairing session.
func (s *Session) HasPSK() bool { return s.pskActive }

// Done is closed when the session ends.
func (s *Session) Done() <-chan struct{} { return s.done }

// Err returns the reason the session ended, or nil after a clean Close.
func (s *Session) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

// Conn returns the KCP-backed net.Conn underlying smux.
func (s *Session) Conn() net.Conn { return s.conn }

// UseDirect attaches a direct carrier and makes it the preferred output path.
// The relay stays readable and is used again if the direct write fails.
func (s *Session) UseDirect(c carrier.Carrier) error {
	if s.transportMode&TransportDirect == 0 {
		return ErrDirectUnavail
	}
	select {
	case <-s.done:
		return io.ErrClosedPipe
	default:
	}

	s.carrierMu.Lock()
	if s.direct == c && s.preferDirect {
		s.carrierMu.Unlock()
		return nil
	}
	old := s.direct
	s.direct = c
	s.preferDirect = true
	s.carrierMu.Unlock()
	s.directOnceReady.Do(func() { close(s.directReady) })

	if old != nil && old != c {
		_ = old.Close()
	}
	s.kcpMu.Lock()
	if !s.closedKCP {
		s.kcp.ResetRTO()
	}
	s.kcpMu.Unlock()
	go s.directReadLoop(c)
	return nil
}

// DirectActive reports whether output currently prefers the direct carrier.
func (s *Session) DirectActive() bool {
	s.carrierMu.Lock()
	defer s.carrierMu.Unlock()
	return s.direct != nil && s.preferDirect
}

// DirectCarrier returns the current direct carrier, if any.
func (s *Session) DirectCarrier() carrier.Carrier {
	s.carrierMu.Lock()
	defer s.carrierMu.Unlock()
	return s.direct
}

// CloseDirect closes the current direct carrier. The session falls back to
// the relay if it is still open; otherwise the session closes.
func (s *Session) CloseDirect() error {
	s.carrierMu.Lock()
	direct := s.direct
	s.direct = nil
	s.preferDirect = false
	relayClosed := s.relayClosed
	s.carrierMu.Unlock()
	var err error
	if direct != nil {
		err = direct.Close()
	}
	if relayClosed {
		s.closeWithErr(io.ErrClosedPipe)
	}
	return err
}

// RequireDirect blocks application data on the relay carrier until a direct
// carrier is active. Control records (including direct signaling) still use
// the relay so the direct carrier can be established.
func (s *Session) RequireDirect() {
	s.carrierMu.Lock()
	s.requireDirect = true
	s.carrierMu.Unlock()
}

// CloseRelay closes the relay carrier after a direct switch. It is idempotent.
func (s *Session) CloseRelay() error {
	s.carrierMu.Lock()
	if s.relayClosed {
		s.carrierMu.Unlock()
		return nil
	}
	s.relayClosed = true
	s.carrierMu.Unlock()
	return s.relay.Close()
}

// RelayClosed reports whether the relay carrier has been closed.
func (s *Session) RelayClosed() bool {
	s.carrierMu.Lock()
	defer s.carrierMu.Unlock()
	return s.relayClosed
}

// WaitDirectFirst blocks until the first KCP packet arrives on the direct
// carrier, proving the peer has switched too.
func (s *Session) WaitDirectFirst(ctx context.Context) error {
	select {
	case <-s.directFirst:
		return nil
	case <-s.done:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Session) output(buf []byte, size int) {
	pkt := make([]byte, size)
	copy(pkt, buf[:size])
	select {
	case s.out <- pkt:
	case <-s.done:
	}
}

func (s *Session) send(p []byte) error {
	s.kcpMu.Lock()
	defer s.kcpMu.Unlock()
	if s.closedKCP {
		return io.ErrClosedPipe
	}
	for len(p) > 0 {
		n := len(p)
		if n > maxKCPChunk {
			n = maxKCPChunk
		}
		if sent := s.kcp.Send(p[:n]); sent < 0 {
			return fmt.Errorf("tunnel: kcp send failed (%d)", sent)
		}
		p = p[n:]
	}
	return nil
}

func (s *Session) input(pkt []byte) {
	s.kcpMu.Lock()
	if s.closedKCP {
		s.kcpMu.Unlock()
		return
	}
	s.kcp.Input(pkt, kcp.IKCP_PACKET_REGULAR, false)
	msgs := drainKCP(s.kcp)
	s.kcpMu.Unlock()
	s.recv.pushAll(msgs)
}

func drainKCP(k *kcp.KCP) [][]byte {
	var msgs [][]byte
	for {
		size := k.PeekSize()
		if size < 0 {
			return msgs
		}
		buf := make([]byte, size)
		n := k.Recv(buf)
		if n < 0 {
			return msgs
		}
		msgs = append(msgs, buf[:n])
	}
}

func (s *Session) updateLoop() {
	ticker := time.NewTicker(kcpUpdateInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			s.kcpMu.Lock()
			if s.closedKCP {
				s.kcpMu.Unlock()
				continue
			}
			s.kcp.Update()
			msgs := drainKCP(s.kcp)
			s.kcpMu.Unlock()
			s.recv.pushAll(msgs)
		}
	}
}

func (s *Session) writeLoop() {
	for {
		select {
		case <-s.done:
			return
		case pkt := <-s.out:
			s.writePacket(pkt)
		}
	}
}

func (s *Session) writePacket(pkt []byte) {
	s.carrierMu.Lock()
	direct := s.direct
	useDirect := direct != nil && s.preferDirect
	relayClosed := s.relayClosed
	s.carrierMu.Unlock()

	if useDirect {
		if err := direct.WriteFrame(context.Background(), pkt); err == nil {
			return
		}
		s.carrierMu.Lock()
		if s.direct == direct {
			s.direct = nil
			s.preferDirect = false
		}
		s.carrierMu.Unlock()
		_ = direct.Close()
	}

	if relayClosed {
		s.closeWithErr(io.ErrClosedPipe)
		return
	}

	frame, err := s.rec.seal(recordData, pkt)
	if err != nil {
		s.closeWithErr(err)
		return
	}
	if err := s.relay.WriteFrame(context.Background(), frame); err != nil {
		s.relayFailed(fmt.Errorf("tunnel: relay write: %w", err))
	}
}

func (s *Session) relayFailed(err error) {
	s.carrierMu.Lock()
	directActive := s.direct != nil && s.preferDirect
	s.relayClosed = true
	s.carrierMu.Unlock()
	if directActive {
		// The relay is expected to disappear after a direct switch.
		return
	}
	s.closeWithErr(err)
}

func (s *Session) directReadLoop(c carrier.Carrier) {
	for {
		frame, err := c.ReadFrame(context.Background())
		if err != nil {
			s.carrierMu.Lock()
			wasDirect := s.direct == c
			if wasDirect {
				s.direct = nil
				s.preferDirect = false
			}
			relayClosed := s.relayClosed
			s.carrierMu.Unlock()
			_ = c.Close()
			if wasDirect && relayClosed {
				s.closeWithErr(io.ErrClosedPipe)
			}
			return
		}
		s.directOnce.Do(func() { close(s.directFirst) })
		s.input(frame)
	}
}

func (s *Session) relayReadLoop() {
	for {
		data, text, err := s.readRelayFrame(context.Background())
		if err != nil {
			s.relayFailed(fmt.Errorf("tunnel: relay read: %w", err))
			return
		}
		record := data
		if text {
			record, err = decodeRelayControl(data)
			if err != nil {
				s.closeWithErr(err)
				return
			}
		}
		kind, plain, err := s.rec.open(record)
		if err != nil {
			s.closeWithErr(err)
			return
		}
		if kind == recordControl {
			msg, err := decodeControl(plain)
			if err != nil {
				s.closeWithErr(err)
				return
			}
			if s.isClosing() {
				return
			}
			s.enqueueControl(msg)
			continue
		}
		s.input(plain)
	}
}

func (s *Session) readRelayFrame(ctx context.Context) ([]byte, bool, error) {
	if fc, ok := s.relay.(carrier.FrameCarrier); ok {
		return fc.ReadFrames(ctx)
	}
	frame, err := s.relay.ReadFrame(ctx)
	return frame, false, err
}

// Close ends the session.
func (s *Session) Close() error {
	s.closeWithErr(nil)
	return nil
}

func (s *Session) isClosing() bool { return s.closing.Load() }

func (s *Session) closeWithErr(err error) {
	s.closeOnce.Do(func() {
		s.closing.Store(true)
		s.errMu.Lock()
		s.err = err
		s.errMu.Unlock()
		close(s.done)

		s.kcpMu.Lock()
		s.closedKCP = true
		s.kcpMu.Unlock()
		s.recv.close()
		s.resMu.Lock()
		mux := s.mux
		control := s.control
		controlLoop := s.controlLoop
		s.resMu.Unlock()

		// On wasm the scheduler is cooperative: wake the control reader first,
		// and give any remaining stream readers an expired deadline before
		// closing the mux session.
		if controlLoop {
			if control != nil {
				_ = control.SetReadDeadline(time.Now())
			}
			<-s.controlDone
		}
		s.streamsMu.Lock()
		for c := range s.streams {
			_ = c.SetReadDeadline(time.Now())
			_ = c.SetWriteDeadline(time.Now())
		}
		s.streamsMu.Unlock()

		if mux != nil {
			_ = mux.Close()
		}
		if control != nil {
			_ = control.Close()
		}

		s.carrierMu.Lock()
		direct := s.direct
		s.direct = nil
		s.preferDirect = false
		s.carrierMu.Unlock()
		if direct != nil {
			_ = direct.Close()
		}
		_ = s.relay.Close()
	})
}
