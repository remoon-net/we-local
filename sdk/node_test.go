package sdk

import (
	"io"
	"net/http"
	"testing"
	"time"

	"remoon.net/well-net/relay"
)

type testConfig struct {
	domain string
	direct relay.DirectConfig
	peers  []PeerConfig
	device *DeviceConfig
}

func (c *testConfig) Domain() string                { return c.domain }
func (c *testConfig) Direct() relay.DirectConfig    { return c.direct }
func (c *testConfig) Peers() []PeerConfig           { return c.peers }
func (c *testConfig) Device() (*DeviceConfig, bool) { return c.device, c.device != nil }

func TestNewNodeFromConfig(t *testing.T) {
	node, err := NewNode(&testConfig{
		device: &DeviceConfig{
			DeviceConfig: relay.DeviceConfig{
				LinkURLs:   []string{"ws://127.0.0.1:1/api/salt/link/ep/token"},
				BackoffMin: 10 * time.Millisecond,
				BackoffMax: 20 * time.Millisecond,
			},
			Services: map[string]http.Handler{
				"echo": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.WriteString(w, "ok")
				}),
			},
		},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := NewNode(&testConfig{}); err == nil {
		t.Fatal("NewNode without device or outbound peer succeeded")
	}
}
