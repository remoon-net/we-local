//go:build !js

package relay

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"

	"remoon.net/we-local/carrier"
)

// serveSSHDeviceOnce dials sshd described by u and starts a reverse TCP
// forward (ssh -R) exposing the device whip handler.
// URL format: ssh://user:pass@sshd.host:22/80/127.0.0.1
func serveSSHDeviceOnce(ctx context.Context, u *url.URL, handler func(context.Context, carrier.Carrier), onConnected func()) error {
	user := ""
	pass := ""
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	port := u.Port()
	if port == "" {
		port = "22"
	}
	addr := net.JoinHostPort(u.Hostname(), port)

	cfg := &ssh.ClientConfig{
		User:            user,
		Auth:            []ssh.AuthMethod{ssh.Password(pass)},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		BannerCallback:  func(string) error { return nil },
	}

	dialer := net.Dialer{Timeout: 10 * time.Second}
	nc, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("relay: dial ssh %s: %w", addr, err)
	}
	stopDial := context.AfterFunc(ctx, func() { _ = nc.Close() })
	c, chans, reqs, err := ssh.NewClientConn(nc, addr, cfg)
	stopDial()
	if err != nil {
		_ = nc.Close()
		return fmt.Errorf("relay: ssh handshake %s: %w", addr, err)
	}
	client := ssh.NewClient(c, chans, reqs)
	defer client.Close()
	stopClient := context.AfterFunc(ctx, func() { _ = client.Close() })
	defer stopClient()

	rhost, rport := "127.0.0.1", "80"
	paths := strings.SplitN(u.Path, "/", 4)
	if len(paths) >= 2 && paths[1] != "" {
		rport = paths[1]
	}
	if len(paths) >= 3 && paths[2] != "" {
		rhost = paths[2]
	}
	raddr := net.JoinHostPort(rhost, rport)
	ln, err := client.Listen("tcp", raddr)
	if err != nil {
		return fmt.Errorf("relay: ssh listen %s: %w", raddr, err)
	}
	defer ln.Close()

	whip := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveWhip(ctx, w, r, handler)
	})
	if onConnected != nil {
		onConnected()
	}
	return serveDeviceHTTP(ctx, ln, whip, func() {
		_ = client.Close()
		_ = ln.Close()
	})
}
