//go:build !js

package relay

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"remoon.net/we-local/tunnel"
)

type testSSHServer struct {
	addr     string
	listener net.Listener
	config   *ssh.ServerConfig

	mu       sync.Mutex
	forwards map[string]net.Listener
	conns    []*ssh.ServerConn
}

func startTestSSHServer(t *testing.T, user, pass string) *testSSHServer {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ssh host key: %v", err)
	}
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatalf("new ssh signer: %v", err)
	}
	cfg := &ssh.ServerConfig{
		PasswordCallback: func(c ssh.ConnMetadata, password []byte) (*ssh.Permissions, error) {
			if c.User() == user && string(password) == pass {
				return nil, nil
			}
			return nil, errors.New("denied")
		},
	}
	cfg.AddHostKey(signer)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ssh: %v", err)
	}
	s := &testSSHServer{
		addr:     ln.Addr().String(),
		listener: ln,
		config:   cfg,
		forwards: make(map[string]net.Listener),
	}
	go s.serve()
	t.Cleanup(s.Close)
	return s
}

func (s *testSSHServer) serve() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

func (s *testSSHServer) handleConn(raw net.Conn) {
	sconn, chans, reqs, err := ssh.NewServerConn(raw, s.config)
	if err != nil {
		_ = raw.Close()
		return
	}
	s.mu.Lock()
	s.conns = append(s.conns, sconn)
	s.mu.Unlock()

	go func() {
		for ch := range chans {
			_ = ch.Reject(ssh.UnknownChannelType, "not supported")
		}
	}()
	for req := range reqs {
		s.handleRequest(sconn, req)
	}
}

func (s *testSSHServer) handleRequest(sconn *ssh.ServerConn, req *ssh.Request) {
	reply := func(ok bool) {
		if req.WantReply {
			_ = req.Reply(ok, nil)
		}
	}
	switch req.Type {
	case "tcpip-forward":
		var payload struct {
			Addr string
			Port uint32
		}
		if err := ssh.Unmarshal(req.Payload, &payload); err != nil {
			reply(false)
			return
		}
		bindAddr := net.JoinHostPort(payload.Addr, strconv.FormatUint(uint64(payload.Port), 10))
		ln, err := net.Listen("tcp", bindAddr)
		if err != nil {
			reply(false)
			return
		}
		s.mu.Lock()
		s.forwards[bindAddr] = ln
		s.mu.Unlock()
		reply(true)
		go s.acceptForward(sconn, ln, payload.Addr, payload.Port)
	case "cancel-tcpip-forward":
		var payload struct {
			Addr string
			Port uint32
		}
		if err := ssh.Unmarshal(req.Payload, &payload); err == nil {
			key := net.JoinHostPort(payload.Addr, strconv.FormatUint(uint64(payload.Port), 10))
			s.mu.Lock()
			ln := s.forwards[key]
			delete(s.forwards, key)
			s.mu.Unlock()
			if ln != nil {
				_ = ln.Close()
			}
		}
		reply(true)
	default:
		reply(false)
	}
}

func (s *testSSHServer) acceptForward(sconn *ssh.ServerConn, ln net.Listener, addr string, port uint32) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go s.forwardConn(sconn, conn, addr, port)
	}
}

func (s *testSSHServer) forwardConn(sconn *ssh.ServerConn, conn net.Conn, addr string, port uint32) {
	defer conn.Close()
	origin, ok := conn.RemoteAddr().(*net.TCPAddr)
	if !ok {
		return
	}
	ch, reqs, err := sconn.OpenChannel("forwarded-tcpip", ssh.Marshal(struct {
		Addr       string
		Port       uint32
		OriginAddr string
		OriginPort uint32
	}{
		Addr:       addr,
		Port:       port,
		OriginAddr: origin.IP.String(),
		OriginPort: uint32(origin.Port),
	}))
	if err != nil {
		return
	}
	go ssh.DiscardRequests(reqs)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(ch, conn)
		_ = ch.CloseWrite()
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(conn, ch)
	}()
	wg.Wait()
	_ = ch.Close()
}

func (s *testSSHServer) Close() {
	_ = s.listener.Close()
	s.mu.Lock()
	for _, ln := range s.forwards {
		_ = ln.Close()
	}
	s.forwards = make(map[string]net.Listener)
	conns := s.conns
	s.conns = nil
	s.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestServeDeviceSSHLink(t *testing.T) {
	sshSrv := startTestSSHServer(t, "tester", "secret")
	remotePort := freeTCPPort(t)
	hostID, visitorID := deviceTestIdentities(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURL:    fmt.Sprintf("ssh://tester:secret@%s/%d/127.0.0.1", sshSrv.addr, remotePort),
			Handler:    echoDeviceHandler(hostID, visitorID),
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()

	cfg := tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 3 * time.Second,
	}
	whipURL := fmt.Sprintf("ws://127.0.0.1:%d/api/salt/whip/ep1", remotePort)
	var sess *tunnel.Session
	deadline := time.Now().Add(5 * time.Second)
	for {
		dialCtx, dialCancel := context.WithTimeout(ctx, time.Second)
		s, err := DialFailover(dialCtx, []string{whipURL}, cfg)
		dialCancel()
		if err == nil {
			sess = s
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dial ssh-exposed whip %s: %v", whipURL, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	defer sess.Close()
	echoOverSession(t, sess, "via-ssh-link")

	cancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeDevice did not stop after cancel")
	}
}
