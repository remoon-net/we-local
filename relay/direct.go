package relay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/tunnel"
)

const (
	directSignalType       = "direct"
	directDataChannelLabel = "we-local"
	defaultDirectTimeout   = 30 * time.Second
	directVerifyTimeout    = 5 * time.Second
	directDrainWindow      = 500 * time.Millisecond
	defaultRetryMin        = time.Second
	defaultRetryMax        = 30 * time.Second
	directMonitorInterval  = 50 * time.Millisecond
)

// ErrDirectLost reports that a direct-only session lost its direct carrier.
var ErrDirectLost = errors.New("relay: direct connection lost")

// Policy controls how a session uses the WebRTC direct carrier.
type Policy string

const (
	// PolicyAuto starts on the relay, upgrades to direct when possible, and
	// retries in the background with exponential backoff on failure.
	PolicyAuto Policy = "auto"
	// PolicyRelayOnly never attempts direct transport.
	PolicyRelayOnly Policy = "relay_only"
	// PolicyDirectOnly requires direct transport; failure closes the session.
	PolicyDirectOnly Policy = "direct_only"
)

// DirectConfig configures the WebRTC direct upgrade.
type DirectConfig struct {
	// STUN lists STUN server URLs. Empty means host candidates only.
	STUN []string
	// Timeout bounds one signaling + DataChannel open attempt.
	Timeout time.Duration
	// IncludeLoopback adds loopback ICE candidates (useful for local tests).
	IncludeLoopback bool
	// Policy defaults to PolicyAuto.
	Policy Policy
	// RetryMin and RetryMax bound the auto retry backoff.
	RetryMin time.Duration
	RetryMax time.Duration
}

func (cfg DirectConfig) policy() Policy {
	switch cfg.Policy {
	case PolicyRelayOnly, PolicyDirectOnly:
		return cfg.Policy
	default:
		return PolicyAuto
	}
}

func (cfg DirectConfig) retryBounds() (time.Duration, time.Duration) {
	min := cfg.RetryMin
	if min <= 0 {
		min = defaultRetryMin
	}
	max := cfg.RetryMax
	if max <= 0 {
		max = defaultRetryMax
	}
	if max < min {
		max = min
	}
	return min, max
}

type directSignal struct {
	Type      string                   `json:"type"`
	Attempt   string                   `json:"attempt,omitempty"`
	SDP       string                   `json:"sdp,omitempty"`
	Candidate *webrtc.ICECandidateInit `json:"candidate,omitempty"`
}

// connectDirectAttempt is a test seam for RunDirect retry/policy tests.
var connectDirectAttempt = ConnectDirect

func newDirectAttemptID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func iceServers(urls []string) []webrtc.ICEServer {
	if len(urls) == 0 {
		return nil
	}
	return []webrtc.ICEServer{{URLs: urls}}
}

// ConnectDirect upgrades an established relay-backed session to a WebRTC
// DataChannel. Signaling travels over the encrypted session control channel
// (WS text frames before the switch). Once the DataChannel opens it becomes
// the preferred KCP carrier; after the peer's first direct packet arrives and
// a drain window passes, the relay is closed. offerer must be true on exactly
// one of the two sides.
func ConnectDirect(ctx context.Context, sess *tunnel.Session, offerer bool, cfg DirectConfig) error {
	if sess.TransportMode()&tunnel.TransportDirect == 0 {
		return tunnel.ErrDirectUnavail
	}
	if sess.RelayClosed() {
		return io.ErrClosedPipe
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultDirectTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	attempt := newDirectAttemptID()
	var attemptMu sync.Mutex
	currentAttempt := attempt
	if !offerer {
		currentAttempt = ""
	}
	getAttempt := func() string {
		attemptMu.Lock()
		defer attemptMu.Unlock()
		return currentAttempt
	}

	pc, err := newPeerConnection(cfg)
	if err != nil {
		return fmt.Errorf("relay: create peer connection: %w", err)
	}
	success := false
	defer func() {
		if !success {
			_ = pc.Close()
		}
	}()

	var candMu sync.Mutex
	remoteSet := false
	var pending []webrtc.ICECandidateInit
	addRemoteCandidate := func(init webrtc.ICECandidateInit) {
		candMu.Lock()
		defer candMu.Unlock()
		if !remoteSet {
			pending = append(pending, init)
			return
		}
		_ = pc.AddICECandidate(init)
	}
	setRemoteDescription := func(desc webrtc.SessionDescription) error {
		if err := pc.SetRemoteDescription(desc); err != nil {
			return err
		}
		candMu.Lock()
		remoteSet = true
		flush := pending
		pending = nil
		for _, c := range flush {
			_ = pc.AddICECandidate(c)
		}
		candMu.Unlock()
		return nil
	}

	pc.OnICECandidate(func(candidate *webrtc.ICECandidate) {
		if candidate == nil {
			return
		}
		init := candidate.ToJSON()
		payload, err := json.Marshal(directSignal{Type: "candidate", Attempt: getAttempt(), Candidate: &init})
		if err != nil {
			return
		}
		_ = sess.SendControl(ctx, directSignalType, payload)
	})

	offerCh := make(chan webrtc.SessionDescription, 1)
	answerCh := make(chan webrtc.SessionDescription, 1)
	sigErr := make(chan error, 1)
	sigCtx, stopSignals := context.WithCancel(ctx)
	defer stopSignals()

	go func() {
		for {
			typ, payload, readErr := sess.RecvControl(sigCtx)
			if readErr != nil {
				select {
				case sigErr <- readErr:
				default:
				}
				return
			}
			if typ != directSignalType {
				continue
			}
			var sig directSignal
			if err := json.Unmarshal(payload, &sig); err != nil {
				continue
			}
			switch sig.Type {
			case "offer":
				if offerer {
					continue
				}
				attemptMu.Lock()
				if currentAttempt == "" {
					currentAttempt = sig.Attempt
				}
				expected := currentAttempt
				attemptMu.Unlock()
				if sig.Attempt != expected {
					continue
				}
				select {
				case offerCh <- webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: sig.SDP}:
				default:
				}
			case "answer":
				if !offerer || sig.Attempt != getAttempt() {
					continue
				}
				select {
				case answerCh <- webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: sig.SDP}:
				default:
				}
			case "candidate":
				if sig.Attempt != getAttempt() {
					continue
				}
				if sig.Candidate != nil {
					addRemoteCandidate(*sig.Candidate)
				}
			}
		}
	}()

	dcCh := make(chan *carrier.DataChannelCarrier, 1)
	var dcCarrier *carrier.DataChannelCarrier

	if offerer {
		ordered := false
		maxRetransmits := uint16(0)
		dc, dcErr := pc.CreateDataChannel(directDataChannelLabel, &webrtc.DataChannelInit{
			Ordered:        &ordered,
			MaxRetransmits: &maxRetransmits,
		})
		if dcErr != nil {
			return fmt.Errorf("relay: create datachannel: %w", dcErr)
		}
		dcCarrier = carrier.NewDataChannelCarrier(dc)

		offer, offerErr := pc.CreateOffer(nil)
		if offerErr != nil {
			return fmt.Errorf("relay: create offer: %w", offerErr)
		}
		payload, err := json.Marshal(directSignal{Type: "offer", Attempt: attempt, SDP: offer.SDP})
		if err != nil {
			return err
		}
		if err := sess.SendControl(ctx, directSignalType, payload); err != nil {
			return fmt.Errorf("relay: send offer: %w", err)
		}
		if err := pc.SetLocalDescription(offer); err != nil {
			return fmt.Errorf("relay: set local offer: %w", err)
		}

		select {
		case answer := <-answerCh:
			if err := setRemoteDescription(answer); err != nil {
				return fmt.Errorf("relay: set remote answer: %w", err)
			}
		case err := <-sigErr:
			return err
		case <-sess.Done():
			return io.ErrClosedPipe
		case <-ctx.Done():
			return ctx.Err()
		}
	} else {
		pc.OnDataChannel(func(dc *webrtc.DataChannel) {
			c := carrier.NewDataChannelCarrier(dc)
			select {
			case dcCh <- c:
			default:
			}
		})

		select {
		case offer := <-offerCh:
			if err := setRemoteDescription(offer); err != nil {
				return fmt.Errorf("relay: set remote offer: %w", err)
			}
			answer, answerErr := pc.CreateAnswer(nil)
			if answerErr != nil {
				return fmt.Errorf("relay: create answer: %w", answerErr)
			}
			if err := pc.SetLocalDescription(answer); err != nil {
				return fmt.Errorf("relay: set local answer: %w", err)
			}
			payload, err := json.Marshal(directSignal{Type: "answer", Attempt: getAttempt(), SDP: answer.SDP})
			if err != nil {
				return err
			}
			if err := sess.SendControl(ctx, directSignalType, payload); err != nil {
				return fmt.Errorf("relay: send answer: %w", err)
			}
		case err := <-sigErr:
			return err
		case <-sess.Done():
			return io.ErrClosedPipe
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if dcCarrier == nil {
		select {
		case dcCarrier = <-dcCh:
		case err := <-sigErr:
			return err
		case <-sess.Done():
			return io.ErrClosedPipe
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	select {
	case <-dcCarrier.Opened():
	case err := <-sigErr:
		return err
	case <-sess.Done():
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	}

	if err := sess.UseDirect(dcCarrier); err != nil {
		_ = dcCarrier.Close()
		return err
	}

	go func() {
		verifyCtx, verifyCancel := context.WithTimeout(context.Background(), directVerifyTimeout)
		defer verifyCancel()
		if err := sess.WaitDirectFirst(verifyCtx); err != nil {
			return
		}
		time.Sleep(directDrainWindow)
		_ = sess.CloseRelay()
	}()
	go func() {
		select {
		case <-sess.Done():
		case <-dcCarrier.Done():
		}
		_ = pc.Close()
	}()

	success = true
	return nil
}

// RunDirect enforces a direct-transport policy for the lifetime of the
// session. It blocks until ctx is done or the session ends (or, for
// direct_only, until direct fails and the session is closed).
func RunDirect(ctx context.Context, sess *tunnel.Session, offerer bool, cfg DirectConfig) error {
	policy := cfg.policy()
	if policy == PolicyDirectOnly {
		sess.RequireDirect()
	}
	if policy == PolicyRelayOnly {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sess.Done():
			return nil
		}
	}
	if sess.TransportMode()&tunnel.TransportDirect == 0 {
		if policy == PolicyDirectOnly {
			_ = sess.Close()
			return tunnel.ErrDirectUnavail
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sess.Done():
			return nil
		}
	}
	if policy == PolicyDirectOnly {
		if err := connectDirectAttempt(ctx, sess, offerer, cfg); err != nil {
			_ = sess.Close()
			return err
		}
		err := waitDirectDrop(ctx, sess)
		if errors.Is(err, io.ErrClosedPipe) {
			return nil
		}
		if err != nil {
			return err
		}
		_ = sess.Close()
		return ErrDirectLost
	}

	retryMin, retryMax := cfg.retryBounds()
	backoff := retryMin
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-sess.Done():
			return nil
		default:
		}
		err := connectDirectAttempt(ctx, sess, offerer, cfg)
		if err == nil {
			backoff = retryMin
			werr := waitDirectDrop(ctx, sess)
			if errors.Is(werr, io.ErrClosedPipe) {
				return nil
			}
			if werr != nil {
				return werr
			}
			// Direct was lost while the relay is still open; retry.
			continue
		}
		if errors.Is(err, tunnel.ErrDirectUnavail) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-sess.Done():
				return nil
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-sess.Done():
			return nil
		default:
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-sess.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		backoff *= 2
		if backoff > retryMax {
			backoff = retryMax
		}
	}
}

// waitDirectDrop waits until the direct carrier is lost (returns nil while the
// relay is still open), the session ends, or ctx is done.
func waitDirectDrop(ctx context.Context, sess *tunnel.Session) error {
	ticker := time.NewTicker(directMonitorInterval)
	defer ticker.Stop()
	for {
		if !sess.DirectActive() {
			if sess.RelayClosed() {
				select {
				case <-sess.Done():
					return io.ErrClosedPipe
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sess.Done():
			return io.ErrClosedPipe
		case <-ticker.C:
		}
	}
}
