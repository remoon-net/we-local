package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/shynome/websocket"

	"remoon.net/we-local/carrier"
)

const (
	linkSubprotocol  = "wshttp"
	linkSubprotocol2 = "link"
	whipHandlerPath  = "/api/salt/whip/"

	defaultBackoffMin = time.Second
	defaultBackoffMax = 30 * time.Second
)

// DeviceConfig configures the salt-linker device side.
type DeviceConfig struct {
	// LinkURL is the full linker link URL. Native builds accept the
	// salt-linker WebSocket URL wss://<linker>/api/salt/link/{ep}/{token}
	// and reverse SSH tunnels ssh://user:pass@sshd.host:22/80/127.0.0.1.
	LinkURL string
	// LinkURLs lists additional linkers to connect to concurrently. LinkURL,
	// when set, is tried as well.
	LinkURLs []string
	// Handler receives each friend carrier accepted on /api/salt/whip/.
	// It typically runs tunnel.Accept and blocks for the session lifetime.
	Handler func(ctx context.Context, c carrier.Carrier)
	// BackoffMin and BackoffMax bound the reconnect delay.
	BackoffMin time.Duration
	BackoffMax time.Duration
}

// DeviceLinkStatus describes the current state of one device link connection.
type DeviceLinkStatus struct {
	Connected bool
	Err       error
}

// DeviceLink supervises one link URL and exposes its connection status.
type DeviceLink struct {
	linkURL string
	cfgFn   func() (DeviceConfig, error)

	mu        sync.Mutex
	connected bool
	err       error
}

// NewDeviceLink creates a link worker for linkURL. cfg is consulted on each
// connect attempt. Call Run to start serving the link.
func NewDeviceLink(linkURL string, cfg func() (DeviceConfig, error)) *DeviceLink {
	return &DeviceLink{linkURL: linkURL, cfgFn: cfg}
}

// Status returns the current connection state of the link.
func (l *DeviceLink) Status() DeviceLinkStatus {
	l.mu.Lock()
	defer l.mu.Unlock()
	return DeviceLinkStatus{Connected: l.connected, Err: l.err}
}

func (l *DeviceLink) markConnected() {
	l.mu.Lock()
	l.connected = true
	l.err = nil
	l.mu.Unlock()
}

func (l *DeviceLink) markFailed(err error) {
	l.mu.Lock()
	l.connected = false
	l.err = err
	l.mu.Unlock()
}

// ServeDevice keeps the link WebSocket connected to salt-linker, serving the
// API salt-linker proxies to the device over yamux: HTTP requests arrive as
// yamux streams, and friend whip upgrades are accepted as tunnel carriers.
func ServeDevice(ctx context.Context, cfg DeviceConfig) error {
	return serveDeviceURLs(ctx, cfg, func() (DeviceConfig, error) { return cfg, nil })
}

// ServeDeviceWithConfig is like ServeDevice but asks cfg for the current
// configuration on each link reconnect, so handler, link URL, or backoff
// changes take effect when a link reconnects.
func ServeDeviceWithConfig(ctx context.Context, cfg func() (DeviceConfig, error)) error {
	if cfg == nil {
		return errors.New("relay: device config func is required")
	}
	initial, err := cfg()
	if err != nil {
		return err
	}
	if len(deviceLinkURLs(initial)) == 0 {
		return errors.New("relay: link url is required")
	}
	if initial.Handler == nil {
		return errors.New("relay: whip handler is required")
	}
	return superviseDeviceLinks(ctx, cfg)
}

// ServeDeviceLink keeps one device link URL connected, reading cfg on each
// reconnect. Callers manage the active URL set themselves.
func ServeDeviceLink(ctx context.Context, linkURL string, cfg func() (DeviceConfig, error)) error {
	if linkURL == "" {
		return errors.New("relay: link url is required")
	}
	if cfg == nil {
		return errors.New("relay: device config func is required")
	}
	return serveDeviceLinkWithConfig(ctx, linkURL, cfg)
}

type deviceWorker struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type deviceWorkerExit struct {
	worker *deviceWorker
	url    string
	err    error
}

func superviseDeviceLinks(ctx context.Context, cfg func() (DeviceConfig, error)) error {
	workers := make(map[string]*deviceWorker)
	exitCh := make(chan deviceWorkerExit, 16)
	var wg sync.WaitGroup
	defer func() {
		for _, w := range workers {
			w.cancel()
		}
		wg.Wait()
	}()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		current, err := cfg()
		if err != nil {
			if !waitBackoff(ctx, defaultBackoffMin) {
				return ctx.Err()
			}
			continue
		}
		wanted := make(map[string]struct{})
		for _, u := range deviceLinkURLs(current) {
			wanted[u] = struct{}{}
		}
		for u, w := range workers {
			if _, ok := wanted[u]; !ok {
				w.cancel()
				delete(workers, u)
			}
		}
		for u := range wanted {
			if _, ok := workers[u]; ok {
				continue
			}
			wctx, cancel := context.WithCancel(ctx)
			w := &deviceWorker{cancel: cancel, done: make(chan struct{})}
			workers[u] = w
			wg.Add(1)
			go func(linkURL string, wctx context.Context, w *deviceWorker) {
				defer wg.Done()
				defer close(w.done)
				runErr := serveDeviceLinkWithConfig(wctx, linkURL, cfg)
				select {
				case exitCh <- deviceWorkerExit{worker: w, url: linkURL, err: runErr}:
				case <-ctx.Done():
				}
			}(u, wctx, w)
		}
		if len(workers) == 0 {
			if !waitBackoff(ctx, defaultBackoffMin) {
				return ctx.Err()
			}
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case exit := <-exitCh:
			if w, ok := workers[exit.url]; ok && w == exit.worker {
				w.cancel()
				<-w.done
				delete(workers, exit.url)
			}
			if exit.err != nil {
				if !waitBackoff(ctx, defaultBackoffMin) {
					return ctx.Err()
				}
			}
		}
	}
}

func serveDeviceURLs(ctx context.Context, initial DeviceConfig, cfg func() (DeviceConfig, error)) error {
	urls := deviceLinkURLs(initial)
	if len(urls) == 0 {
		return errors.New("relay: link url is required")
	}
	if initial.Handler == nil {
		return errors.New("relay: whip handler is required")
	}
	if len(urls) == 1 {
		return serveDeviceLinkWithConfig(ctx, urls[0], cfg)
	}
	var wg sync.WaitGroup
	for _, u := range urls {
		wg.Add(1)
		go func(linkURL string) {
			defer wg.Done()
			_ = serveDeviceLinkWithConfig(ctx, linkURL, cfg)
		}(u)
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func deviceLinkURLs(cfg DeviceConfig) []string {
	seen := make(map[string]struct{}, len(cfg.LinkURLs)+1)
	var urls []string
	add := func(u string) {
		if u == "" {
			return
		}
		if _, ok := seen[u]; ok {
			return
		}
		seen[u] = struct{}{}
		urls = append(urls, u)
	}
	add(cfg.LinkURL)
	for _, u := range cfg.LinkURLs {
		add(u)
	}
	return urls
}

func serveDeviceLink(ctx context.Context, linkURL string, cfg DeviceConfig) error {
	return serveDeviceLinkWithConfig(ctx, linkURL, func() (DeviceConfig, error) { return cfg, nil })
}

func serveDeviceLinkWithConfig(ctx context.Context, linkURL string, cfgFn func() (DeviceConfig, error)) error {
	return NewDeviceLink(linkURL, cfgFn).Run(ctx)
}

// Run keeps the link connected until ctx is done or the link URL is no
// longer configured.
func (l *DeviceLink) Run(ctx context.Context) error {
	backoff := time.Duration(0)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		cfg, err := l.cfgFn()
		if err != nil {
			if backoff <= 0 {
				backoff = defaultBackoffMin
			}
			if !waitBackoff(ctx, backoff) {
				return ctx.Err()
			}
			backoff = nextBackoff(backoff, defaultBackoffMax)
			continue
		}
		if cfg.Handler == nil {
			return errors.New("relay: whip handler is required")
		}
		if !deviceLinkConfigured(l.linkURL, cfg) {
			return nil
		}
		minBackoff, maxBackoff := deviceBackoff(cfg)
		if backoff < minBackoff {
			backoff = minBackoff
		}
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
		start := time.Now()
		err = serveDeviceOnce(ctx, l.linkURL, cfg.Handler, l.markConnected)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			err = errors.New("relay: link closed")
		}
		l.markFailed(err)
		if time.Since(start) >= maxBackoff {
			backoff = minBackoff
		}
		if !waitBackoff(ctx, backoff) {
			return ctx.Err()
		}
		backoff = nextBackoff(backoff, maxBackoff)
	}
}

func waitBackoff(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func deviceLinkConfigured(linkURL string, cfg DeviceConfig) bool {
	for _, u := range deviceLinkURLs(cfg) {
		if u == linkURL {
			return true
		}
	}
	return false
}

func deviceBackoff(cfg DeviceConfig) (time.Duration, time.Duration) {
	minBackoff := cfg.BackoffMin
	if minBackoff <= 0 {
		minBackoff = defaultBackoffMin
	}
	maxBackoff := cfg.BackoffMax
	if maxBackoff <= 0 {
		maxBackoff = defaultBackoffMax
	}
	if maxBackoff < minBackoff {
		maxBackoff = minBackoff
	}
	return minBackoff, maxBackoff
}

func serveDeviceOnce(ctx context.Context, linkURL string, handler func(context.Context, carrier.Carrier), onConnected func()) error {
	u, err := url.Parse(linkURL)
	if err != nil {
		return fmt.Errorf("relay: parse link url: %w", err)
	}
	if strings.EqualFold(u.Scheme, "ssh") {
		return serveSSHDeviceOnce(ctx, u, handler, onConnected)
	}

	conn, resp, err := websocket.Dial(ctx, linkURL, &websocket.DialOptions{
		Subprotocols: []string{linkSubprotocol, linkSubprotocol2},
	})
	if err != nil {
		if resp != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_ = resp.Body.Close()
			return fmt.Errorf("relay: link rejected (%d %s): %w", resp.StatusCode, string(body), err)
		}
		return fmt.Errorf("relay: dial link: %w", err)
	}
	defer conn.CloseNow()

	netConn := websocket.NetConn(ctx, conn, websocket.MessageBinary)
	sess, err := yamux.Server(netConn, yamuxConfig())
	if err != nil {
		return err
	}
	defer sess.Close()

	mux := http.NewServeMux()
	mux.HandleFunc(whipHandlerPath, func(w http.ResponseWriter, r *http.Request) {
		ServeWhip(ctx, w, r, handler)
	})
	if onConnected != nil {
		onConnected()
	}
	return serveDeviceHTTP(ctx, sess, mux, func() {
		_ = sess.Close()
		_ = conn.CloseNow()
	})
}

func serveDeviceHTTP(ctx context.Context, ln net.Listener, handler http.Handler, cleanup func()) error {
	var connsMu sync.Mutex
	conns := make(map[net.Conn]struct{})
	srv := &http.Server{
		Handler: handler,
		ConnState: func(c net.Conn, state http.ConnState) {
			connsMu.Lock()
			defer connsMu.Unlock()
			switch state {
			case http.StateNew:
				conns[c] = struct{}{}
			case http.StateClosed:
				delete(conns, c)
			}
		},
	}

	stop := context.AfterFunc(ctx, func() {
		// Expire all link streams/connections before closing the session. Under
		// the cooperative wasm scheduler a Stream.Read blocked in WAIT spins
		// once shutdownCh closes, freezing the page.
		connsMu.Lock()
		for c := range conns {
			_ = c.SetDeadline(time.Now())
		}
		connsMu.Unlock()
		_ = srv.Close()
		if cleanup != nil {
			cleanup()
		}
	})
	defer stop()

	err := srv.Serve(ln)
	if err != nil && !errors.Is(err, http.ErrServerClosed) && ctx.Err() == nil {
		return err
	}
	return nil
}

// ServeWhip upgrades r to a friend whip WebSocket and runs handler with the
// resulting carrier for the duration of the session.
func ServeWhip(ctx context.Context, w http.ResponseWriter, r *http.Request, handler func(context.Context, carrier.Carrier)) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns: []string{"*"},
		Subprotocols:   []string{WhipSubprotocol},
	})
	if err != nil {
		return
	}
	c := carrier.NewWSCarrier(conn)
	defer c.Close()
	handler(ctx, c)
}

func yamuxConfig() *yamux.Config {
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	cfg.EnableKeepAlive = true
	cfg.KeepAliveInterval = 30 * time.Second
	return cfg
}
