package sdk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"remoon.net/well-net/carrier"
	"remoon.net/well-net/gateway"
	"remoon.net/well-net/relay"
	"remoon.net/well-net/tunnel"
)

// Node is a running well-net node built from a Config. Outbound managers and
// the device server are started by NewNode; call Close to stop them.
type Node struct {
	cfg         Config
	ctx         context.Context
	cancel      context.CancelFunc
	gateway     *gateway.Node
	managers    []*relay.Manager
	deviceErrCh chan error

	closeOnce sync.Once
	closeErr  error
}

// NewNode validates cfg and starts the node. It builds the manager/device set
// from the current config; peer credential, link, handler, and service changes
// are picked up on the next reconnect or request.
func NewNode(cfg Config) (*Node, error) {
	if cfg == nil {
		return nil, errors.New("wellnet: config is required")
	}
	domain := cfg.Domain()
	defaultDirect := cfg.Direct()
	peers := cfg.Peers()
	if err := validatePeers(peers); err != nil {
		return nil, err
	}
	device, hasDevice := cfg.Device()
	if hasDevice {
		d := applyDeviceDefaultDirect(*device, defaultDirect)
		device = &d
	}

	outbound := make([]PeerConfig, 0, len(peers))
	for _, peer := range peers {
		if len(peer.WhipURLs) > 0 {
			peer.ManagerConfig = applyDefaultDirect(peer.ManagerConfig, defaultDirect)
			outbound = append(outbound, peer)
		}
	}
	if !hasDevice && len(outbound) == 0 {
		return nil, errors.New("wellnet: config requires device or at least one peer with whipURLs")
	}

	var managers []*relay.Manager
	sources := make(map[string]gateway.SessionSource, len(outbound))
	closeManagers := func() {
		for _, m := range managers {
			_ = m.Close()
		}
	}
	for _, peer := range outbound {
		name := peer.Name
		mgr, err := relay.NewManagerWithConfig(func() (relay.ManagerConfig, error) {
			p, ok := findPeer(cfg.Peers(), name)
			if !ok {
				return relay.ManagerConfig{}, fmt.Errorf("wellnet: peer %q not found", name)
			}
			if len(p.WhipURLs) == 0 {
				return relay.ManagerConfig{}, fmt.Errorf("wellnet: peer %q requires whipURLs", name)
			}
			return applyDefaultDirect(p.ManagerConfig, cfg.Direct()), nil
		})
		if err != nil {
			closeManagers()
			return nil, fmt.Errorf("wellnet: peer %q: %w", name, err)
		}
		managers = append(managers, mgr)
		sources[name] = mgr
	}

	var services map[string]http.Handler
	if hasDevice {
		services = device.Services
		if _, err := acceptConfigFor(*device, peers); err != nil {
			closeManagers()
			return nil, err
		}
	}

	gw, err := gateway.NewNode(gateway.NodeConfig{
		Domain:   domain,
		Friends:  sources,
		Services: services,
	})
	if err != nil {
		closeManagers()
		return nil, err
	}
	gw.SetServicesFunc(func() map[string]http.Handler {
		dev, ok := cfg.Device()
		if !ok {
			return nil
		}
		return dev.Services
	})

	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:      cfg,
		ctx:      ctx,
		cancel:   cancel,
		gateway:  gw,
		managers: managers,
	}
	if hasDevice {
		n.deviceErrCh = make(chan error, 1)
		go func() {
			n.deviceErrCh <- relay.ServeDeviceWithConfig(ctx, n.deviceConfig)
		}()
	}
	for _, mgr := range managers {
		go func(m *relay.Manager) {
			_ = m.Run(ctx)
		}(mgr)
	}
	return n, nil
}

func validatePeers(peers []PeerConfig) error {
	seen := make(map[string]struct{}, len(peers))
	for _, peer := range peers {
		if peer.Name == "" {
			return errors.New("wellnet: empty peer name")
		}
		if _, ok := seen[peer.Name]; ok {
			return fmt.Errorf("wellnet: duplicate peer %q", peer.Name)
		}
		seen[peer.Name] = struct{}{}
	}
	return nil
}

func (n *Node) deviceConfig() (relay.DeviceConfig, error) {
	dev, ok := n.cfg.Device()
	if !ok {
		return relay.DeviceConfig{}, errors.New("wellnet: device config unavailable")
	}
	d := applyDeviceDefaultDirect(*dev, n.cfg.Direct())
	d.Handler = n.handleCarrier
	return d.DeviceConfig, nil
}

func (n *Node) handleCarrier(hctx context.Context, c carrier.Carrier) {
	dev, ok := n.cfg.Device()
	if !ok {
		return
	}
	d := applyDeviceDefaultDirect(*dev, n.cfg.Direct())
	accept, err := acceptConfigFor(d, n.cfg.Peers())
	if err != nil {
		return
	}
	sess, err := tunnel.Accept(hctx, c, accept)
	if err != nil {
		return
	}
	defer sess.Close()
	sctx, scancel := context.WithCancel(hctx)
	defer scancel()
	go func() {
		_ = relay.RunDirect(sctx, sess, false, d.Direct)
	}()
	_ = n.gateway.ServeSession(sctx, sess)
}

// Do sends req to <service>.<friend>.<domain> and returns the response.
func (n *Node) Do(req *http.Request) (*http.Response, error) {
	return n.gateway.Do(req)
}

// Fetch performs a GET request to rawURL.
func (n *Node) Fetch(ctx context.Context, rawURL string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	return n.Do(req)
}

// Close stops the node and waits for the device server to exit.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.cancel()
		for _, m := range n.managers {
			_ = m.Close()
		}
		_ = n.gateway.Close()
		if n.deviceErrCh != nil {
			if err := <-n.deviceErrCh; err != nil && !errors.Is(err, context.Canceled) {
				n.closeErr = err
			}
		}
	})
	return n.closeErr
}
