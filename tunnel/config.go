package tunnel

import (
	"errors"
	"time"
)

// ErrIdleTimeout is used when a session is closed because there was no
// application stream activity for the configured idle timeout.
var ErrIdleTimeout = errors.New("tunnel: idle timeout")

const (
	defaultKeepAliveInterval = 30 * time.Second
	defaultKeepAliveTimeout  = 10 * time.Second
	defaultIdleTimeout       = 5 * time.Minute
)

// SessionConfig tunes session keepalive and idle reaping. Zero values use the
// defaults; a negative IdleTimeout disables idle reaping.
type SessionConfig struct {
	KeepAliveInterval time.Duration
	KeepAliveTimeout  time.Duration
	IdleTimeout       time.Duration
}

func (c SessionConfig) withDefaults() SessionConfig {
	if c.KeepAliveInterval <= 0 {
		c.KeepAliveInterval = defaultKeepAliveInterval
	}
	if c.KeepAliveTimeout <= 0 {
		c.KeepAliveTimeout = defaultKeepAliveTimeout
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = defaultIdleTimeout
	}
	if c.IdleTimeout < 0 {
		c.IdleTimeout = 0
	}
	return c
}
