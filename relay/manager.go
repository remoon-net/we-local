package relay

import (
	"context"
	"errors"
	"sync"
	"time"

	"remoon.net/we-local/tunnel"
)

const (
	defaultReconnectMin = time.Second
	defaultReconnectMax = 30 * time.Second
)

// ErrManagerClosed is returned by Manager.Session after Close.
var ErrManagerClosed = errors.New("relay: manager closed")

// ManagerStatus describes the current outbound session of a Manager.
type ManagerStatus struct {
	Connected     bool
	Connecting    bool
	Direct        bool
	TransportMode uint8
	SessionID     string
}

// ManagerConfig configures a reconnecting friend-side session manager.
type ManagerConfig struct {
	// WhipURLs are tried in order for every connection attempt.
	WhipURLs []string
	// Dial configures the Noise handshake (identity, peer, pairing code).
	Dial tunnel.DialConfig
	// Direct configures the direct transport policy and upgrade attempts.
	Direct DirectConfig
	// Offerer selects which side sends the WebRTC offer for this peer.
	Offerer bool
	// OnDemand starts dialing only while Session callers are waiting and stops
	// reconnecting after the current session ends.
	OnDemand bool
	// ReconnectMin and ReconnectMax bound the reconnect backoff.
	ReconnectMin time.Duration
	ReconnectMax time.Duration
	// OnSession is called in its own goroutine for every established
	// outbound session. It may block for the lifetime of the session.
	OnSession func(*tunnel.Session)
}

// Manager maintains a session to a peer: it dials through the first reachable
// linker, enforces the direct policy, and rebuilds a fresh session whenever the
// current one ends.
type Manager struct {
	config func() (ManagerConfig, error)

	mu        sync.Mutex
	current   *tunnel.Session
	ready     chan struct{}
	closed    bool
	runCancel context.CancelFunc
	waiters   int
	demandCh  chan struct{}

	closeOnce sync.Once
	closeCh   chan struct{}
}

// NewManager validates cfg and returns a Manager. Call Run to connect.
func NewManager(cfg ManagerConfig) (*Manager, error) {
	return newManager(func() (ManagerConfig, error) { return cfg, nil })
}

// NewManagerWithConfig is like NewManager but asks cfg for the current
// configuration on every connection attempt, so changes take effect on the
// next reconnect.
func NewManagerWithConfig(cfg func() (ManagerConfig, error)) (*Manager, error) {
	if cfg == nil {
		return nil, errors.New("relay: manager config func is required")
	}
	return newManager(cfg)
}

func newManager(cfg func() (ManagerConfig, error)) (*Manager, error) {
	initial, err := cfg()
	if err != nil {
		return nil, err
	}
	if len(initial.WhipURLs) == 0 {
		return nil, errors.New("relay: manager requires at least one whip url")
	}
	return &Manager{
		config:   cfg,
		ready:    make(chan struct{}),
		demandCh: make(chan struct{}, 1),
		closeCh:  make(chan struct{}),
	}, nil
}

// Run connects and reconnects until ctx is canceled or Close is called.
func (m *Manager) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.runCancel = cancel
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.runCancel = nil
		m.mu.Unlock()
	}()

	minBackoff, maxBackoff := reconnectBounds(ManagerConfig{})
	backoff := minBackoff
	for {
		if err := runCtx.Err(); err != nil {
			return m.exitErr(err)
		}
		cfg, cfgErr := m.config()
		if cfgErr == nil {
			if len(cfg.WhipURLs) == 0 {
				cfgErr = errors.New("relay: manager requires at least one whip url")
			}
		}
		if cfgErr != nil {
			if !m.wait(runCtx, backoff) {
				return m.exitErr(runCtx.Err())
			}
			backoff = nextBackoff(backoff, maxBackoff)
			continue
		}
		if cfg.OnDemand && !m.waitForDemand(runCtx) {
			return m.exitErr(runCtx.Err())
		}
		minBackoff, maxBackoff = reconnectBounds(cfg)
		if backoff < minBackoff {
			backoff = minBackoff
		}
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
		started := time.Now()
		sess, err := DialFailover(runCtx, cfg.WhipURLs, cfg.Dial)
		if err != nil {
			if runCtx.Err() != nil {
				return m.exitErr(runCtx.Err())
			}
			if cfg.OnDemand && !m.hasWaiters() {
				backoff = minBackoff
				continue
			}
			if !m.wait(runCtx, backoff) {
				return m.exitErr(runCtx.Err())
			}
			backoff = nextBackoff(backoff, maxBackoff)
			continue
		}
		if !m.setCurrent(sess) {
			_ = sess.Close()
			return nil
		}
		backoff = minBackoff
		if cfg.Direct.Policy == PolicyDirectOnly {
			sess.RequireDirect()
		}
		if cfg.OnSession != nil {
			go cfg.OnSession(sess)
		}

		sessionCtx, sessionCancel := context.WithCancel(runCtx)
		directDone := make(chan error, 1)
		go func() {
			directDone <- RunDirect(sessionCtx, sess, cfg.Offerer, cfg.Direct)
		}()

		select {
		case <-sess.Done():
		case <-runCtx.Done():
		case <-m.closeCh:
		}
		sessionCancel()
		_ = sess.Close()
		m.clearCurrent(sess)
		select {
		case <-directDone:
		case <-time.After(directShutdownWait):
		}
		if runCtx.Err() != nil {
			return m.exitErr(runCtx.Err())
		}
		if cfg.OnDemand {
			backoff = minBackoff
			continue
		}
		if time.Since(started) >= maxBackoff {
			backoff = minBackoff
		}
		if !m.wait(runCtx, backoff) {
			return m.exitErr(runCtx.Err())
		}
		backoff = nextBackoff(backoff, maxBackoff)
	}
}

func (m *Manager) waitForDemand(ctx context.Context) bool {
	for {
		m.mu.Lock()
		closed := m.closed
		waiters := m.waiters
		m.mu.Unlock()
		if closed {
			return false
		}
		if waiters > 0 {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-m.closeCh:
			return false
		case <-m.demandCh:
		}
	}
}

func (m *Manager) hasWaiters() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.waiters > 0
}

func (m *Manager) beginWait() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	m.waiters++
	select {
	case m.demandCh <- struct{}{}:
	default:
	}
	return true
}

func (m *Manager) endWait() {
	m.mu.Lock()
	if m.waiters > 0 {
		m.waiters--
	}
	m.mu.Unlock()
}

const directShutdownWait = 5 * time.Second

func (m *Manager) exitErr(err error) error {
	if m.isClosed() {
		return nil
	}
	return err
}

func nextBackoff(backoff, max time.Duration) time.Duration {
	backoff *= 2
	if backoff > max {
		return max
	}
	return backoff
}

func reconnectBounds(cfg ManagerConfig) (time.Duration, time.Duration) {
	min := cfg.ReconnectMin
	if min <= 0 {
		min = defaultReconnectMin
	}
	max := cfg.ReconnectMax
	if max <= 0 {
		max = defaultReconnectMax
	}
	if max < min {
		max = min
	}
	return min, max
}

func (m *Manager) wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (m *Manager) setCurrent(sess *tunnel.Session) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	m.current = sess
	close(m.ready)
	m.ready = make(chan struct{})
	return true
}

func (m *Manager) clearCurrent(sess *tunnel.Session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current != sess {
		return
	}
	m.current = nil
	close(m.ready)
	m.ready = make(chan struct{})
}

func (m *Manager) isClosed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

// Status returns a snapshot of the manager's current outbound session.
func (m *Manager) Status() ManagerStatus {
	m.mu.Lock()
	sess := m.current
	waiters := m.waiters
	m.mu.Unlock()
	if sess != nil {
		active := true
		select {
		case <-sess.Done():
			active = false
		default:
		}
		if active {
			return ManagerStatus{
				Connected:     true,
				Direct:        sess.DirectActive(),
				TransportMode: sess.TransportMode(),
				SessionID:     sess.ID(),
			}
		}
	}
	if waiters > 0 {
		return ManagerStatus{Connecting: true}
	}
	return ManagerStatus{}
}

// Session returns the current live session, waiting until one is available or
// ctx is done. After a disconnect it returns the newly rebuilt session. Calls
// waiting for a session count as demand when ManagerConfig.OnDemand is set.
func (m *Manager) Session(ctx context.Context) (*tunnel.Session, error) {
	if !m.beginWait() {
		return nil, ErrManagerClosed
	}
	defer m.endWait()
	for {
		m.mu.Lock()
		closed := m.closed
		sess := m.current
		ch := m.ready
		m.mu.Unlock()
		if closed {
			return nil, ErrManagerClosed
		}
		if sess != nil {
			select {
			case <-sess.Done():
				select {
				case <-ch:
					continue
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			default:
				return sess, nil
			}
		}
		select {
		case <-ch:
			continue
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Close stops reconnecting, closes the current session, and unblocks Session.
func (m *Manager) Close() error {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		cancel := m.runCancel
		sess := m.current
		close(m.ready)
		m.ready = make(chan struct{})
		m.mu.Unlock()
		close(m.closeCh)
		if cancel != nil {
			cancel()
		}
		if sess != nil {
			_ = sess.Close()
		}
	})
	return nil
}
