package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"

	"remoon.net/we-local/tunnel"
)

// hostConfig configures the inbound side of a gateway Node.
type hostConfig struct {
	// Domain is the logical suffix; empty means DefaultDomain.
	Domain string
	// Services maps <service> labels to handlers.
	Services map[string]http.Handler
	// Upstreams maps <service> labels to reverse-proxy targets such as
	// "http://127.0.0.1:3000" or "127.0.0.1:3000".
	Upstreams map[string]string
}

// host dispatches requests from friends to configured HTTP services.
type host struct {
	domain string

	mu           sync.RWMutex
	services     map[string]http.Handler
	servicesFunc func() map[string]http.Handler
}

// newHost validates cfg and returns a host.
func newHost(cfg hostConfig) (*host, error) {
	domain, err := normalizeDomain(cfg.Domain)
	if err != nil {
		return nil, err
	}
	services := make(map[string]http.Handler, len(cfg.Services)+len(cfg.Upstreams))
	add := func(name string, h http.Handler) error {
		name = strings.ToLower(name)
		if name == "" {
			return errors.New("gateway: empty service name")
		}
		if h == nil {
			return fmt.Errorf("gateway: service %q has nil handler", name)
		}
		if _, exists := services[name]; exists {
			return fmt.Errorf("gateway: duplicate service %q", name)
		}
		services[name] = h
		return nil
	}
	for name, h := range cfg.Services {
		if err := add(name, h); err != nil {
			return nil, err
		}
	}
	for name, target := range cfg.Upstreams {
		h, err := NewUpstream(target)
		if err != nil {
			return nil, fmt.Errorf("gateway: upstream %q: %w", name, err)
		}
		if err := add(name, h); err != nil {
			return nil, err
		}
	}
	return &host{domain: domain, services: services}, nil
}

func (h *host) setServicesFunc(fn func() map[string]http.Handler) {
	h.mu.Lock()
	h.servicesFunc = fn
	h.mu.Unlock()
}

func (h *host) lookupService(name string) (http.Handler, bool) {
	h.mu.RLock()
	fn := h.servicesFunc
	services := h.services
	h.mu.RUnlock()
	if fn != nil {
		services = fn()
	}
	for service, handler := range services {
		if strings.EqualFold(service, name) && handler != nil {
			return handler, true
		}
	}
	return nil, false
}

// NewUpstream builds a reverse-proxy handler for target. A missing scheme
// defaults to http.
func NewUpstream(target string) (http.Handler, error) {
	if target == "" {
		return nil, errors.New("empty upstream target")
	}
	if !strings.Contains(target, "://") {
		target = "http://" + target
	}
	u, err := url.Parse(target)
	if err != nil {
		return nil, fmt.Errorf("parse upstream: %w", err)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("upstream %q has no host", target)
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		http.Error(w, "gateway: upstream unavailable", http.StatusBadGateway)
	}
	return proxy, nil
}

// handler returns the service-dispatching HTTP handler. The request Host
// selects the service name.
func (h *host) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		service, _, err := parseHost(r.Host, h.domain)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		handler, ok := h.lookupService(service)
		if !ok {
			http.Error(w, fmt.Sprintf("%v: %s", ErrUnknownService, service), http.StatusNotFound)
			return
		}
		handler.ServeHTTP(w, r)
	})
}

// serveSession serves HTTP requests arriving on session streams until ctx is
// canceled or sess ends.
func (h *host) serveSession(ctx context.Context, sess *tunnel.Session, remote net.Addr) error {
	if sess == nil {
		return errors.New("gateway: nil session")
	}
	ln := newSessionListener(ctx, sess, remote)
	srv := &http.Server{Handler: h.handler()}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		_ = srv.Close()
		<-errCh
		return ctx.Err()
	case <-sess.Done():
		_ = srv.Close()
		<-errCh
		return nil
	case serveErr := <-errCh:
		if errors.Is(serveErr, http.ErrServerClosed) {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-sess.Done():
			return nil
		default:
			return serveErr
		}
	}
}

func (h *host) serveListener(ctx context.Context, ln net.Listener) error {
	srv := &http.Server{Handler: h.handler()}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		_ = srv.Close()
		<-errCh
		return ctx.Err()
	case serveErr := <-errCh:
		if errors.Is(serveErr, http.ErrServerClosed) {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return serveErr
	}
}

type sessionListener struct {
	ctx    context.Context
	cancel context.CancelFunc
	sess   *tunnel.Session
	remote net.Addr
}

func newSessionListener(parent context.Context, sess *tunnel.Session, remote net.Addr) *sessionListener {
	ctx, cancel := context.WithCancel(parent)
	return &sessionListener{ctx: ctx, cancel: cancel, sess: sess, remote: remote}
}

type remoteAddrConn struct {
	net.Conn
	remote net.Addr
}

func (c remoteAddrConn) RemoteAddr() net.Addr { return c.remote }

func (l *sessionListener) Accept() (net.Conn, error) {
	if err := l.ctx.Err(); err != nil {
		return nil, net.ErrClosed
	}
	conn, err := l.sess.AcceptStream(l.ctx)
	if err != nil {
		if l.ctx.Err() != nil {
			return nil, net.ErrClosed
		}
		return nil, err
	}
	if l.remote != nil {
		return remoteAddrConn{Conn: conn, remote: l.remote}, nil
	}
	return conn, nil
}

func (l *sessionListener) Close() error {
	l.cancel()
	return nil
}

func (l *sessionListener) Addr() net.Addr {
	return gatewayAddr{}
}

type gatewayAddr struct{}

func (gatewayAddr) Network() string { return "we-local" }
func (gatewayAddr) String() string  { return "we-local" }
