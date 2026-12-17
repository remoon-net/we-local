package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"remoon.net/well-net/carrier"
	"remoon.net/well-net/tunnel"
)

type staticSource struct {
	sess *tunnel.Session
}

func (s staticSource) Session(ctx context.Context) (*tunnel.Session, error) {
	return s.sess, nil
}

func newTestSessionPair(t *testing.T) (dialSess, acceptSess *tunnel.Session) {
	t.Helper()
	p := carrier.NewMemoryPair(64)
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}

	type result struct {
		sess *tunnel.Session
		err  error
	}
	acceptCh := make(chan result, 1)
	go func() {
		sess, err := tunnel.Accept(context.Background(), p.B, tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 2 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		})
		acceptCh <- result{sess: sess, err: err}
	}()
	dialSess, err = tunnel.Dial(context.Background(), p.A, tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 2 * time.Second,
		Session:          tunnel.SessionConfig{IdleTimeout: -1},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("accept: %v", res.err)
	}
	acceptSess = res.sess
	t.Cleanup(func() {
		_ = dialSess.Close()
		_ = acceptSess.Close()
	})
	return dialSess, acceptSess
}

func startHost(t *testing.T, host *Host, sess *tunnel.Session) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- host.ServeSession(ctx, sess)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-errCh:
		case <-time.After(2 * time.Second):
		}
	})
	return cancel, errCh
}

func TestClientHostHTTPRoundTrip(t *testing.T) {
	dialSess, acceptSess := newTestSessionPair(t)

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream", "yes")
		_, _ = io.WriteString(w, "upstream:"+r.URL.RequestURI())
	}))
	t.Cleanup(backend.Close)

	host, err := NewHost(HostConfig{
		Services: map[string]http.Handler{
			"echo": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				w.Header().Set("X-Echo-Header", r.Header.Get("X-Req"))
				w.Header().Add("X-Multi", "a")
				w.Header().Add("X-Multi", "b")
				w.WriteHeader(http.StatusCreated)
				fmt.Fprintf(w, "%s %s %s %s", r.Method, r.URL.RequestURI(), r.Host, body)
			}),
		},
		Upstreams: map[string]string{
			"up": backend.URL,
		},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	startHost(t, host, acceptSess)

	client, err := NewClient(ClientConfig{
		Friends: map[string]SessionSource{
			"alice": staticSource{sess: dialSess},
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	req, err := http.NewRequest(http.MethodPost, "http://echo.alice.well.localhost:8080/hello?x=1", strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("X-Req", "value")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusCreated)
	}
	if got, want := string(body), "POST /hello?x=1 echo.alice.well.localhost:8080 payload"; got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}
	if got := resp.Header.Get("X-Echo-Header"); got != "value" {
		t.Fatalf("X-Echo-Header = %q, want value", got)
	}
	if got := resp.Header.Values("X-Multi"); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("X-Multi = %v, want [a b]", got)
	}

	upResp, err := client.Do(mustRequest(t, http.MethodGet, "http://up.alice.well.localhost/path?q=1", nil))
	if err != nil {
		t.Fatalf("Do upstream: %v", err)
	}
	upBody, _ := io.ReadAll(upResp.Body)
	_ = upResp.Body.Close()
	if got, want := string(upBody), "upstream:/path?q=1"; got != want {
		t.Fatalf("upstream body = %q, want %q", got, want)
	}
	if got := upResp.Header.Get("X-Upstream"); got != "yes" {
		t.Fatalf("X-Upstream = %q, want yes", got)
	}

	large := bytes.Repeat([]byte("0123456789abcdef"), 16<<10)
	largeResp, err := client.Do(mustRequest(t, http.MethodPost, "http://echo.alice.well.localhost/big", bytes.NewReader(large)))
	if err != nil {
		t.Fatalf("Do large: %v", err)
	}
	largeBody, err := io.ReadAll(largeResp.Body)
	_ = largeResp.Body.Close()
	if err != nil {
		t.Fatalf("read large body: %v", err)
	}
	if !bytes.HasSuffix(largeBody, large) {
		t.Fatalf("large response did not echo full %d-byte body (got %d)", len(large), len(largeBody))
	}
}

func TestClientErrors(t *testing.T) {
	dialSess, acceptSess := newTestSessionPair(t)
	host, err := NewHost(HostConfig{
		Services: map[string]http.Handler{
			"echo": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, "ok")
			}),
		},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	startHost(t, host, acceptSess)
	client, err := NewClient(ClientConfig{
		Friends: map[string]SessionSource{"alice": staticSource{sess: dialSess}},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	if _, err := client.Do(mustRequest(t, http.MethodGet, "http://echo.bob.well.localhost/", nil)); !errors.Is(err, ErrUnknownFriend) {
		t.Fatalf("unknown friend err = %v, want ErrUnknownFriend", err)
	}
	if _, err := client.Do(mustRequest(t, http.MethodGet, "http://echo.well.localhost/", nil)); !errors.Is(err, ErrInvalidHost) {
		t.Fatalf("invalid host err = %v, want ErrInvalidHost", err)
	}
	resp, err := client.Do(mustRequest(t, http.MethodGet, "http://missing.alice.well.localhost/", nil))
	if err != nil {
		t.Fatalf("missing service Do: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing service status = %d, want 404", resp.StatusCode)
	}
}

func TestClientHandler(t *testing.T) {
	dialSess, acceptSess := newTestSessionPair(t)
	host, err := NewHost(HostConfig{
		Services: map[string]http.Handler{
			"echo": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, "handler:"+r.URL.Path)
			}),
		},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	startHost(t, host, acceptSess)
	client, err := NewClient(ClientConfig{
		Friends: map[string]SessionSource{"alice": staticSource{sess: dialSess}},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	req := httptest.NewRequest(http.MethodGet, "http://localhost/via-handler", nil)
	req.Host = "echo.alice.well.localhost:8080"
	rec := httptest.NewRecorder()
	client.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%q", rec.Code, rec.Body.String())
	}
	if got, want := rec.Body.String(), "handler:/via-handler"; got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}

	req = httptest.NewRequest(http.MethodGet, "http://localhost/x", nil)
	req.Host = "echo.bob.well.localhost:8080"
	rec = httptest.NewRecorder()
	client.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown friend handler status = %d, want 404", rec.Code)
	}
}

func TestParseHost(t *testing.T) {
	service, friend, err := parseHost("Echo.Alice.Well.Localhost:8080", DefaultDomain)
	if err != nil {
		t.Fatalf("parseHost: %v", err)
	}
	if service != "echo" || friend != "alice" {
		t.Fatalf("parseHost = %q, %q; want echo, alice", service, friend)
	}
	for _, host := range []string{"", "echo.well.localhost", "a.echo.alice.well.localhost", "echo.alice.example.com"} {
		if _, _, err := parseHost(host, DefaultDomain); !errors.Is(err, ErrInvalidHost) {
			t.Fatalf("parseHost(%q) err = %v, want ErrInvalidHost", host, err)
		}
	}
}

func mustRequest(t *testing.T, method, rawURL string, body io.Reader) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, rawURL, body)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	return req
}
