package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"

	"remoon.net/we-local/tunnel"
)

// SessionSource provides a live tunnel session, waiting until one is ready.
// *relay.Manager satisfies SessionSource.
type SessionSource interface {
	Session(ctx context.Context) (*tunnel.Session, error)
}

// StreamOpener opens one raw tunnel stream to a friend label. sdk.Node's
// OpenStream method satisfies it.
type StreamOpener func(ctx context.Context, friend string) (net.Conn, error)

// clientConfig configures the outbound side of a gateway Node.
type clientConfig struct {
	// Domain is the logical suffix; empty means DefaultDomain.
	Domain string
	// Friends maps <friend> labels to their session sources.
	Friends map[string]SessionSource
	// OpenStream, when set, opens streams directly instead of using Friends.
	OpenStream StreamOpener
}

// client turns requests addressed to <service>.<friend>.<domain> or
// <friend>.<domain> (implicit service "@") into HTTP/1.1 requests over smux
// streams of the friend's tunnel session.
type client struct {
	domain     string
	openStream StreamOpener

	mu          sync.RWMutex
	friends     map[string]SessionSource
	friendsFunc func() map[string]SessionSource
	transport   *http.Transport
}

func (c *client) setFriendsFunc(fn func() map[string]SessionSource) {
	c.mu.Lock()
	c.friendsFunc = fn
	c.mu.Unlock()
}

func (c *client) friendSource(name string) (SessionSource, bool) {
	c.mu.RLock()
	fn := c.friendsFunc
	friends := c.friends
	c.mu.RUnlock()
	if fn != nil {
		friends = fn()
	}
	if src, ok := friends[name]; ok && src != nil {
		return src, true
	}
	for friend, src := range friends {
		if strings.EqualFold(friend, name) && src != nil {
			return src, true
		}
	}
	return nil, false
}

// newClient validates cfg and returns a client.
func newClient(cfg clientConfig) (*client, error) {
	domain, err := normalizeDomain(cfg.Domain)
	if err != nil {
		return nil, err
	}
	friends := make(map[string]SessionSource, len(cfg.Friends))
	for name, src := range cfg.Friends {
		name = strings.ToLower(name)
		if name == "" {
			return nil, errors.New("gateway: empty friend name")
		}
		if src == nil {
			return nil, fmt.Errorf("gateway: friend %q has nil session source", name)
		}
		friends[name] = src
	}
	c := &client{
		domain:     domain,
		friends:    friends,
		openStream: cfg.OpenStream,
	}
	c.transport = &http.Transport{
		Proxy:             nil,
		DisableKeepAlives: true,
		DialContext:       c.dialContext,
	}
	return c, nil
}

func (c *client) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	_, friend, err := parseHost(addr, c.domain)
	if err != nil {
		return nil, err
	}
	if c.openStream != nil {
		stream, err := c.openStream(ctx, friend)
		if err != nil {
			return nil, fmt.Errorf("gateway: open stream %q: %w", friend, err)
		}
		return stream, nil
	}
	src, ok := c.friendSource(friend)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownFriend, friend)
	}
	sess, err := src.Session(ctx)
	if err != nil {
		return nil, fmt.Errorf("gateway: session %q: %w", friend, err)
	}
	stream, err := sess.OpenStream(ctx)
	if err != nil {
		// The session may have been replaced by a reconnect between Session and
		// OpenStream; retry once on a newer session.
		if fresh, ferr := src.Session(ctx); ferr == nil && fresh != sess {
			if s, oerr := fresh.OpenStream(ctx); oerr == nil {
				return s, nil
			}
		}
		return nil, fmt.Errorf("gateway: open stream %q: %w", friend, err)
	}
	return stream, nil
}

// do sends req over the friend's tunnel and returns the peer response. The
// request URL host must be <service>.<friend>.<domain> or <friend>.<domain>.
func (c *client) do(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("gateway: nil request")
	}
	if req.URL.Scheme != "http" {
		return nil, fmt.Errorf("%w: unsupported scheme %q", ErrInvalidHost, req.URL.Scheme)
	}
	_, friend, err := parseHost(req.URL.Host, c.domain)
	if err != nil {
		return nil, err
	}
	if c.openStream == nil {
		if _, ok := c.friendSource(friend); !ok {
			return nil, fmt.Errorf("%w: %s", ErrUnknownFriend, friend)
		}
	}
	removeHopByHopHeaders(req.Header)
	return c.transport.RoundTrip(req)
}

// handler returns an http.Handler suitable for a local HTTP gateway. Inbound
// requests keep their Host header, which selects <service>.<friend> or
// <friend>.
func (c *client) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outURL := *r.URL
		outURL.Scheme = "http"
		outURL.Host = r.Host
		outReq := r.Clone(r.Context())
		outReq.URL = &outURL
		outReq.RequestURI = ""
		outReq.Host = r.Host

		resp, err := c.do(outReq)
		if err != nil {
			writeClientError(w, err)
			return
		}
		defer resp.Body.Close()
		removeHopByHopHeaders(resp.Header)
		copyHeaders(w.Header(), resp.Header)
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	})
}

// close releases idle transport resources.
func (c *client) close() error {
	c.transport.CloseIdleConnections()
	return nil
}

func writeClientError(w http.ResponseWriter, err error) {
	status := http.StatusBadGateway
	switch {
	case errors.Is(err, ErrInvalidHost), errors.Is(err, ErrUnknownFriend), errors.Is(err, ErrUnknownService):
		status = http.StatusNotFound
	case errors.Is(err, context.DeadlineExceeded):
		status = http.StatusGatewayTimeout
	case errors.Is(err, context.Canceled):
		status = 499
	}
	http.Error(w, err.Error(), status)
}

func copyHeaders(dst, src http.Header) {
	for k, values := range src {
		for _, v := range values {
			dst.Add(k, v)
		}
	}
}

var hopByHopHeaders = []string{
	"Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

func removeHopByHopHeaders(h http.Header) {
	for _, f := range h.Values("Connection") {
		for _, sf := range strings.Split(f, ",") {
			if sf = strings.TrimSpace(sf); sf != "" {
				h.Del(sf)
			}
		}
	}
	for _, k := range hopByHopHeaders {
		h.Del(k)
	}
}
