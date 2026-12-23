package sdk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/gateway"
	"remoon.net/we-local/relay"
	"remoon.net/we-local/tunnel"
)

type linkWorker struct {
	cancel context.CancelFunc
	link   *relay.DeviceLink
}

const (
	PeerTransportRelay  = "relay"
	PeerTransportDirect = "direct"
)

// ErrPeerNotConnected reports an outbound request to a peer that has neither an
// outbound manager nor an active inbound session.
var ErrPeerNotConnected = errors.New("welocal: peer not connected")

// PeerStatus describes the current tunnel connection state of one peer.
type PeerStatus struct {
	Name       string
	Connected  bool
	Connecting bool
	Transport  string
	Outbound   bool
	Inbound    bool
	SessionID  string
}

// LinkStatus describes the current connection state of one device link URL.
type LinkStatus struct {
	Connected bool
	Err       error
}

// Node is a running we-local node built from a Config. NewNode consumes Config
// once to build the initial state; later changes are made imperatively through
// AddPeer / UpdatePeer / RemovePeer, link and service methods, and
// SetDeviceOptions. Call Close to stop all background work.
type Node struct {
	ctx     context.Context
	cancel  context.CancelFunc
	gateway *gateway.Node

	profilesMu     sync.RWMutex
	profiles       map[string]Profile
	defaultProfile string

	peersMu sync.RWMutex
	peers   map[string]PeerConfig

	onPairedMu sync.RWMutex
	onPaired   func(name string, peerPublic []byte)

	mu       sync.Mutex
	closed   bool
	managers map[string]*relay.Manager
	device   DeviceOptions
	services map[string]http.Handler
	links    map[string]*linkWorker
	inbound  map[*tunnel.Session]string

	wg        sync.WaitGroup
	closeOnce sync.Once
}

// NewNode validates cfg and starts the node.
func NewNode(cfg Config) (*Node, error) {
	if cfg == nil {
		return nil, errors.New("welocal: config is required")
	}
	peerList := cfg.Peers()
	if err := validatePeers(peerList); err != nil {
		return nil, err
	}
	profiles := normalizeProfiles(cfg.Profiles())
	defaultProfile := cfg.DefaultProfile()
	peers := make(map[string]PeerConfig, len(peerList))
	for _, peer := range peerList {
		normalized, err := normalizePeerConfig(peer)
		if err != nil {
			return nil, err
		}
		normalized, err = resolvePeerProfile(normalized, profiles, defaultProfile)
		if err != nil {
			return nil, err
		}
		peers[normalized.Name] = normalized
	}

	deviceOpts := DeviceOptions{}
	services := make(map[string]http.Handler)
	var initialLinks []string
	if device, ok := cfg.Device(); ok {
		d := *device
		if _, _, err := acceptConfigFor(d, peerList); err != nil {
			return nil, err
		}
		deviceOpts = deviceOptionsFrom(d)
		var err error
		services, err = normalizeServices(d.Services)
		if err != nil {
			return nil, err
		}
		initialLinks = linkURLsFromConfig(d.DeviceConfig)
	}

	gw, err := gateway.NewNode(gateway.NodeConfig{Domain: cfg.Domain()})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		ctx:            ctx,
		cancel:         cancel,
		gateway:        gw,
		profiles:       profiles,
		defaultProfile: defaultProfile,
		peers:          peers,
		managers:       make(map[string]*relay.Manager),
		device:         deviceOpts,
		services:       services,
		links:          make(map[string]*linkWorker),
		inbound:        make(map[*tunnel.Session]string),
	}
	gw.SetFriendsFunc(n.friendSources)
	gw.SetServicesFunc(n.serviceHandlers)

	n.mu.Lock()
	for name, peer := range peers {
		if len(peer.WhipURLs) > 0 {
			n.startManagerLocked(name)
		}
	}
	for _, linkURL := range initialLinks {
		n.startLinkLocked(linkURL)
	}
	n.mu.Unlock()
	return n, nil
}

func validatePeers(peers []PeerConfig) error {
	seen := make(map[string]struct{}, len(peers))
	for _, peer := range peers {
		if peer.Name == "" {
			return errors.New("welocal: empty peer name")
		}
		if _, ok := seen[peer.Name]; ok {
			return fmt.Errorf("welocal: duplicate peer %q", peer.Name)
		}
		seen[peer.Name] = struct{}{}
	}
	return nil
}

// SetOnPaired installs a callback invoked after a pairing-mode peer completes
// its first inbound handshake. The callback receives the peer name and the
// peer static key that was just written back to the peer config.
func (n *Node) SetOnPaired(fn func(name string, peerPublic []byte)) {
	n.onPairedMu.Lock()
	n.onPaired = fn
	n.onPairedMu.Unlock()
}

func (n *Node) onPairedFunc() func(name string, peerPublic []byte) {
	n.onPairedMu.RLock()
	defer n.onPairedMu.RUnlock()
	return n.onPaired
}

func (n *Node) peerConfig(name string) (PeerConfig, bool) {
	n.peersMu.RLock()
	defer n.peersMu.RUnlock()
	peer, ok := n.peers[name]
	return peer, ok
}

func (n *Node) currentPeers() []PeerConfig {
	n.peersMu.RLock()
	defer n.peersMu.RUnlock()
	peers := make([]PeerConfig, 0, len(n.peers))
	for _, peer := range n.peers {
		peers = append(peers, peer)
	}
	return peers
}

func (n *Node) friendSources() map[string]gateway.SessionSource {
	n.peersMu.RLock()
	defer n.peersMu.RUnlock()
	sources := make(map[string]gateway.SessionSource, len(n.peers))
	for name := range n.peers {
		sources[name] = peerSessionSource{node: n, name: name}
	}
	return sources
}

// peerSessionSource resolves a peer's session, preferring an active inbound
// session and otherwise using the outbound manager. Peers without an outbound
// manager and without an active inbound session report ErrPeerNotConnected.
type peerSessionSource struct {
	node *Node
	name string
}

func (s peerSessionSource) Session(ctx context.Context) (*tunnel.Session, error) {
	n := s.node
	for {
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			return nil, errors.New("welocal: node is closed")
		}
		mgr := n.managers[s.name]
		var inbound *tunnel.Session
		for sess, peerName := range n.inbound {
			if peerName == s.name && sessionActive(sess) {
				inbound = sess
				break
			}
		}
		n.mu.Unlock()
		if inbound != nil {
			return inbound, nil
		}
		if mgr == nil {
			return nil, ErrPeerNotConnected
		}
		sess, err := mgr.Session(ctx)
		if err == nil {
			return sess, nil
		}
		if errors.Is(err, relay.ErrManagerClosed) && ctx.Err() == nil {
			continue
		}
		return nil, err
	}
}

func (n *Node) serviceHandlers() map[string]http.Handler {
	n.mu.Lock()
	defer n.mu.Unlock()
	handlers := make(map[string]http.Handler, len(n.services))
	for name, handler := range n.services {
		handlers[name] = handler
	}
	return handlers
}

// PeerStatus reports the connection state of a configured peer. The second
// return value is false when the peer is not configured.
func (n *Node) PeerStatus(name string) (PeerStatus, bool) {
	n.peersMu.RLock()
	_, exists := n.peers[name]
	n.peersMu.RUnlock()
	if !exists {
		return PeerStatus{}, false
	}

	status := PeerStatus{Name: name}
	n.mu.Lock()
	mgr := n.managers[name]
	var inbound []*tunnel.Session
	for sess, peerName := range n.inbound {
		if peerName == name {
			inbound = append(inbound, sess)
		}
	}
	n.mu.Unlock()

	outboundConnecting := false
	if mgr != nil {
		ms := mgr.Status()
		if ms.Connected {
			status.Connected = true
			status.Outbound = true
			status.SessionID = ms.SessionID
			if ms.Direct {
				status.Transport = PeerTransportDirect
			} else {
				status.Transport = PeerTransportRelay
			}
		} else if ms.Connecting {
			outboundConnecting = true
		}
	}
	for _, sess := range inbound {
		if !sessionActive(sess) {
			continue
		}
		status.Connected = true
		status.Inbound = true
		transport := PeerTransportRelay
		if sess.DirectActive() {
			transport = PeerTransportDirect
		}
		if status.Transport != PeerTransportDirect {
			status.Transport = transport
		}
		if status.SessionID == "" {
			status.SessionID = sess.ID()
		}
	}
	if !status.Connected {
		status.Connecting = outboundConnecting
	}
	return status, true
}

// LinkStatuses reports the connection state of every active device link URL.
// URLs that are not configured are omitted.
func (n *Node) LinkStatuses() map[string]LinkStatus {
	n.mu.Lock()
	workers := make(map[string]*linkWorker, len(n.links))
	for linkURL, w := range n.links {
		workers[linkURL] = w
	}
	n.mu.Unlock()
	statuses := make(map[string]LinkStatus, len(workers))
	for linkURL, w := range workers {
		st := w.link.Status()
		statuses[linkURL] = LinkStatus{Connected: st.Connected, Err: st.Err}
	}
	return statuses
}

// PeerStatuses returns the connection state of every configured peer.
func (n *Node) PeerStatuses() map[string]PeerStatus {
	n.peersMu.RLock()
	names := make([]string, 0, len(n.peers))
	for name := range n.peers {
		names = append(names, name)
	}
	n.peersMu.RUnlock()

	statuses := make(map[string]PeerStatus, len(names))
	for _, name := range names {
		if status, ok := n.PeerStatus(name); ok {
			statuses[name] = status
		}
	}
	return statuses
}

func sessionActive(sess *tunnel.Session) bool {
	if sess == nil {
		return false
	}
	select {
	case <-sess.Done():
		return false
	default:
		return true
	}
}

func (n *Node) startManagerLocked(name string) {
	if n.managers[name] != nil {
		return
	}
	mgr, err := relay.NewManagerWithConfig(func() (relay.ManagerConfig, error) {
		peer, ok := n.peerConfig(name)
		if !ok {
			return relay.ManagerConfig{}, fmt.Errorf("welocal: peer %q not found", name)
		}
		if len(peer.WhipURLs) == 0 {
			return relay.ManagerConfig{}, fmt.Errorf("welocal: peer %q requires whipURLs", name)
		}
		cfg := peer.ManagerConfig
		ip := peer.IP
		if ip == "" {
			ip = DefaultPeerIP
		}
		cfg.OnSession = func(sess *tunnel.Session) {
			sctx, cancel := context.WithCancel(n.ctx)
			defer cancel()
			_ = n.gateway.ServeSessionRemote(sctx, sess, ip)
		}
		return cfg, nil
	})
	if err != nil {
		return
	}
	n.managers[name] = mgr
	n.wg.Add(1)
	go func(m *relay.Manager) {
		defer n.wg.Done()
		_ = m.Run(n.ctx)
	}(mgr)
}

// AddPeer adds a friend relationship. Peers with whipURLs also get an outbound
// Manager; all peers are used for inbound handshake verification.
func (n *Node) AddPeer(peer PeerConfig) error {
	if peer.Name == "" {
		return errors.New("welocal: empty peer name")
	}
	normalized, err := normalizePeerConfig(peer)
	if err != nil {
		return err
	}
	normalized, err = n.resolvePeerProfile(normalized)
	if err != nil {
		return err
	}
	peer = normalized
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	n.peersMu.Lock()
	if _, ok := n.peers[peer.Name]; ok {
		n.peersMu.Unlock()
		return fmt.Errorf("welocal: peer %q already exists", peer.Name)
	}
	n.peers[peer.Name] = peer
	n.peersMu.Unlock()
	if len(peer.WhipURLs) > 0 {
		n.startManagerLocked(peer.Name)
	}
	return nil
}

// UpdatePeer replaces an existing friend relationship. Manager changes take
// effect on the next reconnect; adding or removing whipURLs starts or stops the
// outbound Manager immediately.
func (n *Node) UpdatePeer(peer PeerConfig) error {
	if peer.Name == "" {
		return errors.New("welocal: empty peer name")
	}
	normalized, err := normalizePeerConfig(peer)
	if err != nil {
		return err
	}
	normalized, err = n.resolvePeerProfile(normalized)
	if err != nil {
		return err
	}
	peer = normalized
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	n.peersMu.Lock()
	if _, ok := n.peers[peer.Name]; !ok {
		n.peersMu.Unlock()
		return fmt.Errorf("welocal: peer %q not found", peer.Name)
	}
	n.peers[peer.Name] = peer
	n.peersMu.Unlock()
	if len(peer.WhipURLs) > 0 {
		n.startManagerLocked(peer.Name)
		return nil
	}
	if mgr := n.managers[peer.Name]; mgr != nil {
		delete(n.managers, peer.Name)
		_ = mgr.Close()
	}
	return nil
}

// SetProfiles replaces the named transport profiles and updates all peers
// using them. Peers whose direct policy or transport mode changes are
// restarted immediately so existing sessions pick up the new policy.
func (n *Node) SetProfiles(profiles map[string]Profile, defaultProfile string) error {
	normalized := normalizeProfiles(profiles)
	n.profilesMu.Lock()
	n.profiles = normalized
	n.defaultProfile = defaultProfile
	n.profilesMu.Unlock()

	n.peersMu.RLock()
	peers := make([]PeerConfig, 0, len(n.peers))
	for _, peer := range n.peers {
		peers = append(peers, peer)
	}
	n.peersMu.RUnlock()

	for _, peer := range peers {
		updated, err := resolvePeerProfile(peer, normalized, defaultProfile)
		if err != nil && peer.Profile != "" {
			fallback := peer
			fallback.Profile = ""
			if resolved, fallbackErr := resolvePeerProfile(fallback, normalized, defaultProfile); fallbackErr == nil {
				updated, err = resolved, nil
			}
		}
		if err != nil {
			return err
		}
		restart := peer.ManagerConfig.Direct.Policy != updated.ManagerConfig.Direct.Policy ||
			peer.transportMode != updated.transportMode
		if restart {
			if err := n.RemovePeer(peer.Name); err != nil {
				return err
			}
			if err := n.AddPeer(updated); err != nil {
				return err
			}
			continue
		}
		if err := n.UpdatePeer(updated); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) resolvePeerProfile(peer PeerConfig) (PeerConfig, error) {
	n.profilesMu.RLock()
	profiles := n.profiles
	defaultProfile := n.defaultProfile
	n.profilesMu.RUnlock()
	return resolvePeerProfile(peer, profiles, defaultProfile)
}

// RemovePeer removes a friend relationship, closes its outbound Manager and
// session, and closes inbound sessions authenticated as that peer.
func (n *Node) RemovePeer(name string) error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return errors.New("welocal: node is closed")
	}
	n.peersMu.Lock()
	delete(n.peers, name)
	n.peersMu.Unlock()
	mgr := n.managers[name]
	delete(n.managers, name)
	var sessions []*tunnel.Session
	for sess, peerName := range n.inbound {
		if peerName == name {
			sessions = append(sessions, sess)
			delete(n.inbound, sess)
		}
	}
	n.mu.Unlock()

	if mgr != nil {
		_ = mgr.Close()
	}
	for _, sess := range sessions {
		_ = sess.Close()
	}
	return nil
}

func (n *Node) startLinkLocked(linkURL string) {
	if linkURL == "" || n.links[linkURL] != nil {
		return
	}
	lctx, cancel := context.WithCancel(n.ctx)
	link := relay.NewDeviceLink(linkURL, n.deviceConfig)
	worker := &linkWorker{cancel: cancel, link: link}
	n.links[linkURL] = worker
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		_ = link.Run(lctx)
		n.mu.Lock()
		if n.links[linkURL] == worker {
			delete(n.links, linkURL)
		}
		n.mu.Unlock()
	}()
}

func (n *Node) stopLinkLocked(linkURL string) {
	worker := n.links[linkURL]
	if worker == nil {
		return
	}
	delete(n.links, linkURL)
	worker.cancel()
}

func (n *Node) deviceConfig() (relay.DeviceConfig, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	cfg := relay.DeviceConfig{
		BackoffMin: n.device.BackoffMin,
		BackoffMax: n.device.BackoffMax,
		Handler:    n.HandleCarrier,
	}
	for linkURL := range n.links {
		cfg.LinkURLs = append(cfg.LinkURLs, linkURL)
	}
	return cfg, nil
}

// SetDeviceOptions replaces the inbound transport settings. They apply to new
// handshakes and reconnects; link URLs and services are unaffected.
func (n *Node) SetDeviceOptions(opts DeviceOptions) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	n.device = opts
	return nil
}

// AddLinkURL starts a device link connection to linkURL.
func (n *Node) AddLinkURL(linkURL string) error {
	if linkURL == "" {
		return errors.New("welocal: empty link url")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	if n.links[linkURL] != nil {
		return fmt.Errorf("welocal: link url already exists")
	}
	n.startLinkLocked(linkURL)
	return nil
}

// RemoveLinkURL stops the device link connection to linkURL.
func (n *Node) RemoveLinkURL(linkURL string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	n.stopLinkLocked(linkURL)
	return nil
}

// SetLinkURLs replaces the active device link URLs.
func (n *Node) SetLinkURLs(urls []string) error {
	desired := make(map[string]struct{}, len(urls))
	for _, u := range urls {
		if u == "" {
			return errors.New("welocal: empty link url")
		}
		desired[u] = struct{}{}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	for linkURL := range n.links {
		if _, ok := desired[linkURL]; !ok {
			n.stopLinkLocked(linkURL)
		}
	}
	for linkURL := range desired {
		n.startLinkLocked(linkURL)
	}
	return nil
}

func normalizeServices(services map[string]http.Handler) (map[string]http.Handler, error) {
	normalized := make(map[string]http.Handler, len(services))
	for name, handler := range services {
		key, err := validateService(name, handler)
		if err != nil {
			return nil, err
		}
		if _, exists := normalized[key]; exists {
			return nil, fmt.Errorf("welocal: duplicate service %q", key)
		}
		normalized[key] = handler
	}
	return normalized, nil
}

func validateService(name string, handler http.Handler) (string, error) {
	key := strings.ToLower(name)
	if key == "" {
		return "", errors.New("welocal: empty service name")
	}
	if handler == nil {
		return "", fmt.Errorf("welocal: service %q has nil handler", key)
	}
	return key, nil
}

// SetServices replaces all inbound service handlers. They apply on the next
// HTTP request.
func (n *Node) SetServices(services map[string]http.Handler) error {
	normalized, err := normalizeServices(services)
	if err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	n.services = normalized
	return nil
}

// AddService adds one inbound service handler.
func (n *Node) AddService(name string, handler http.Handler) error {
	key, err := validateService(name, handler)
	if err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	if _, exists := n.services[key]; exists {
		return fmt.Errorf("welocal: service %q already exists", key)
	}
	n.services[key] = handler
	return nil
}

// RemoveService removes one inbound service handler.
func (n *Node) RemoveService(name string) error {
	key := strings.ToLower(name)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("welocal: node is closed")
	}
	delete(n.services, key)
	return nil
}

func linkURLsFromConfig(cfg relay.DeviceConfig) []string {
	seen := make(map[string]struct{}, len(cfg.LinkURLs)+1)
	urls := make([]string, 0, len(cfg.LinkURLs)+1)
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

func deviceOptionsFrom(dev DeviceConfig) DeviceOptions {
	return DeviceOptions{
		HandshakeTimeout: dev.HandshakeTimeout,
		Session:          dev.Session,
		BackoffMin:       dev.BackoffMin,
		BackoffMax:       dev.BackoffMax,
	}
}

// HandleCarrier accepts an inbound friend carrier, performs the Noise
// handshake against configured peers and serves the gateway on the session.
// It blocks until the session ends.
func (n *Node) HandleCarrier(hctx context.Context, c carrier.Carrier) {
	n.mu.Lock()
	opts := n.device
	n.mu.Unlock()
	dev := DeviceConfig{
		HandshakeTimeout: opts.HandshakeTimeout,
		Session:          opts.Session,
	}
	accept, matched, err := acceptConfigFor(dev, n.currentPeers())
	if err != nil {
		return
	}
	sess, err := tunnel.Accept(hctx, c, accept)
	if err != nil {
		return
	}
	defer sess.Close()

	remoteIP := ""
	var direct relay.DirectConfig
	if name, peerStatic := matched.get(); name != "" {
		if !n.trackInbound(name, sess) {
			return
		}
		defer n.untrackInbound(sess)
		if peer, ok := n.peerConfig(name); ok {
			remoteIP = peer.IP
			direct = peer.Direct
			if peer.Pairing && len(peerStatic) > 0 && !bytes.Equal(peer.Dial.PeerPublic, peerStatic) {
				peer.Dial.PeerPublic = append([]byte(nil), peerStatic...)
				n.peersMu.Lock()
				if current, exists := n.peers[name]; exists {
					current.Dial.PeerPublic = append([]byte(nil), peerStatic...)
					n.peers[name] = current
				}
				n.peersMu.Unlock()
				if fn := n.onPairedFunc(); fn != nil {
					fn(name, append([]byte(nil), peerStatic...))
				}
			}
		}
	}

	sctx, scancel := context.WithCancel(hctx)
	defer scancel()
	if direct.Policy == relay.PolicyDirectOnly {
		sess.RequireDirect()
	}
	go func() {
		_ = relay.RunDirect(sctx, sess, false, direct)
	}()
	if remoteIP != "" {
		_ = n.gateway.ServeSessionRemote(sctx, sess, remoteIP)
		return
	}
	_ = n.gateway.ServeSession(sctx, sess)
}

func (n *Node) trackInbound(name string, sess *tunnel.Session) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return false
	}
	n.peersMu.RLock()
	_, exists := n.peers[name]
	n.peersMu.RUnlock()
	if !exists {
		return false
	}
	n.inbound[sess] = name
	return true
}

func (n *Node) untrackInbound(sess *tunnel.Session) {
	n.mu.Lock()
	delete(n.inbound, sess)
	n.mu.Unlock()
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

// Close stops the node and waits for all background goroutines to exit.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.mu.Lock()
		n.closed = true
		managers := make([]*relay.Manager, 0, len(n.managers))
		for _, mgr := range n.managers {
			managers = append(managers, mgr)
		}
		n.managers = make(map[string]*relay.Manager)
		for linkURL := range n.links {
			n.stopLinkLocked(linkURL)
		}
		sessions := make([]*tunnel.Session, 0, len(n.inbound))
		for sess := range n.inbound {
			sessions = append(sessions, sess)
		}
		n.inbound = make(map[*tunnel.Session]string)
		n.mu.Unlock()

		n.cancel()
		for _, mgr := range managers {
			_ = mgr.Close()
		}
		for _, sess := range sessions {
			_ = sess.Close()
		}
		n.wg.Wait()
		_ = n.gateway.Close()
	})
	return nil
}
