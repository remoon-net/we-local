package sdk

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"remoon.net/we-local/gateway"
	"remoon.net/we-local/tunnel"
)

// OpenStream opens a raw tunnel stream to peer. The stream is not framed or
// interpreted locally; the peer receives it like any other tunnel stream.
func (n *Node) OpenStream(ctx context.Context, peer string) (net.Conn, error) {
	if peer == "" {
		return nil, errors.New("welocal: empty peer name")
	}
	if _, ok := n.peerConfig(peer); !ok {
		return nil, fmt.Errorf("%w: %s", gateway.ErrUnknownFriend, peer)
	}
	sess, err := (peerSessionSource{node: n, name: peer}).Session(ctx)
	if err != nil {
		return nil, err
	}
	stream, err := sess.OpenStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("welocal: open stream: %w", err)
	}
	return stream, nil
}

// Listen returns a listener for raw inbound tunnel streams from any peer.
// Connections are not framed or interpreted locally; RemoteAddr is set to the
// peer IP when one is configured.
func (n *Node) Listen() net.Listener { return n.listener }

func (n *Node) serveSession(ctx context.Context, sess *tunnel.Session, remoteIP string) error {
	if sess == nil {
		return errors.New("welocal: nil session")
	}
	var remote net.Addr
	if remoteIP != "" {
		ip := net.ParseIP(remoteIP)
		if ip == nil {
			return fmt.Errorf("welocal: invalid remote ip %q", remoteIP)
		}
		remote = &net.TCPAddr{IP: ip, Port: 0}
	}
	for {
		conn, err := sess.AcceptStream(ctx)
		if err != nil {
			return err
		}
		if remote != nil {
			conn = &remoteAddrConn{Conn: conn, remote: remote}
		}
		if err := n.listener.enqueue(ctx, conn); err != nil {
			_ = conn.Close()
			return err
		}
	}
}

type nodeListener struct {
	conns     chan net.Conn
	closed    chan struct{}
	closeOnce sync.Once
}

func newNodeListener() *nodeListener {
	return &nodeListener{
		conns:  make(chan net.Conn),
		closed: make(chan struct{}),
	}
}

func (l *nodeListener) Accept() (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	default:
	}
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *nodeListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *nodeListener) Addr() net.Addr { return nodeAddr{} }

func (l *nodeListener) enqueue(ctx context.Context, conn net.Conn) error {
	select {
	case l.conns <- conn:
		return nil
	case <-l.closed:
		return net.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

type nodeAddr struct{}

func (nodeAddr) Network() string { return "we-local" }
func (nodeAddr) String() string  { return "we-local" }

type remoteAddrConn struct {
	net.Conn
	remote net.Addr
}

func (c *remoteAddrConn) RemoteAddr() net.Addr { return c.remote }

func (c *remoteAddrConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return errors.New("welocal: stream does not support half-close")
}
