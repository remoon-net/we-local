package gateway

import (
	"context"
	"fmt"
	"net"
	"net/http"

	"remoon.net/we-local/tunnel"
)

// NodeConfig configures one gateway node. A node may serve friends (Services /
// Upstreams), visit friends (Friends), or both.
type NodeConfig struct {
	// Domain is the logical suffix; empty means DefaultDomain.
	Domain string
	// Friends maps <friend> labels to outbound session sources.
	Friends map[string]SessionSource
	// OpenStream opens a raw stream to a friend label instead of using Friends.
	OpenStream StreamOpener
	// Services maps <service> labels to inbound HTTP handlers.
	Services map[string]http.Handler
	// Upstreams maps <service> labels to reverse-proxy targets for inbound
	// requests (Go native; JS SDK forwards upstreams via fetch).
	Upstreams map[string]string
}

// Node combines outbound fetch access and inbound service exposure on a
// single object.
type Node struct {
	client *client
	host   *host
}

// NewNode validates cfg and returns a Node.
func NewNode(cfg NodeConfig) (*Node, error) {
	c, err := newClient(clientConfig{Domain: cfg.Domain, Friends: cfg.Friends, OpenStream: cfg.OpenStream})
	if err != nil {
		return nil, err
	}
	h, err := newHost(hostConfig{Domain: cfg.Domain, Services: cfg.Services, Upstreams: cfg.Upstreams})
	if err != nil {
		return nil, err
	}
	return &Node{client: c, host: h}, nil
}

// Do sends req addressed to <service>.<friend>.<domain> or <friend>.<domain>
// through the friend's tunnel and returns the response.
func (n *Node) Do(req *http.Request) (*http.Response, error) {
	return n.client.do(req)
}

// Fetch performs a GET request to rawURL through the friend's tunnel.
func (n *Node) Fetch(ctx context.Context, rawURL string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	return n.Do(req)
}

// ProxyHandler returns a local HTTP handler that forwards requests using
// their Host header as <service>.<friend>.<domain> or <friend>.<domain>.
func (n *Node) ProxyHandler() http.Handler {
	return n.client.handler()
}

// SetServicesFunc installs a live inbound service provider consulted on every
// request. Passing nil falls back to the static Services map.
func (n *Node) SetServicesFunc(fn func() map[string]http.Handler) {
	n.host.setServicesFunc(fn)
}

// SetFriendsFunc installs a live outbound session-source provider consulted on
// every request and dial. Passing nil falls back to the static Friends map.
func (n *Node) SetFriendsFunc(fn func() map[string]SessionSource) {
	n.client.setFriendsFunc(fn)
}

// ServeSession serves inbound friend requests on sess, dispatching by
// <service>. It blocks until ctx is canceled or sess ends.
func (n *Node) ServeSession(ctx context.Context, sess *tunnel.Session) error {
	return n.host.serveSession(ctx, sess, nil)
}

// ServeSessionRemote is like ServeSession but makes inbound requests appear to
// come from remoteIP (r.RemoteAddr = "<remoteIP>:0").
func (n *Node) ServeSessionRemote(ctx context.Context, sess *tunnel.Session, remoteIP string) error {
	ip := net.ParseIP(remoteIP)
	if ip == nil {
		return fmt.Errorf("gateway: invalid remote ip %q", remoteIP)
	}
	return n.host.serveSession(ctx, sess, &net.TCPAddr{IP: ip, Port: 0})
}

// ServeListener serves inbound HTTP requests accepted from ln until ctx is
// canceled or ln stops.
func (n *Node) ServeListener(ctx context.Context, ln net.Listener) error {
	if ln == nil {
		return fmt.Errorf("gateway: nil listener")
	}
	return n.host.serveListener(ctx, ln)
}

// Close releases transport resources used by the node.
func (n *Node) Close() error {
	return n.client.close()
}
