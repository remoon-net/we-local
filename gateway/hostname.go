package gateway

import (
	"errors"
	"fmt"
	"net"
	"strings"
)

// DefaultDomain is the logical suffix used in <service>.<friend>.<domain>.
const DefaultDomain = "we.localhost"

// homeService is the implicit service key selected by <friend>.<domain> hosts.
const homeService = "@"

var (
	// ErrInvalidHost reports a host that does not match <service>.<friend>.<domain>
	// or <friend>.<domain>.
	ErrInvalidHost = errors.New("gateway: invalid host")
	// ErrUnknownFriend reports a friend label with no configured session source.
	ErrUnknownFriend = errors.New("gateway: unknown friend")
	// ErrUnknownService reports a service label with no configured handler.
	ErrUnknownService = errors.New("gateway: unknown service")
)

func normalizeDomain(domain string) (string, error) {
	if domain == "" {
		domain = DefaultDomain
	}
	domain = strings.TrimSuffix(strings.ToLower(domain), ".")
	if domain == "" {
		return "", fmt.Errorf("%w: empty domain", ErrInvalidHost)
	}
	return domain, nil
}

// parseHost splits a logical host into service and friend. <friend>.<domain>
// addresses the friend's homepage (implicit service "@"); an explicit
// <service>.<friend>.<domain> is looked up as an ordinary service name.
func parseHost(hostport, domain string) (service, friend string, err error) {
	host := hostport
	if h, _, splitErr := net.SplitHostPort(hostport); splitErr == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if host == "" {
		return "", "", fmt.Errorf("%w: empty host", ErrInvalidHost)
	}
	labels := strings.Split(host, ".")
	domainLabels := strings.Split(domain, ".")
	prefixLen := len(labels) - len(domainLabels)
	if prefixLen != 1 && prefixLen != 2 {
		return "", "", fmt.Errorf("%w: %q", ErrInvalidHost, hostport)
	}
	for i, label := range domainLabels {
		if labels[prefixLen+i] != label {
			return "", "", fmt.Errorf("%w: %q", ErrInvalidHost, hostport)
		}
	}
	switch prefixLen {
	case 1:
		service = homeService
		friend = labels[0]
	case 2:
		service = labels[0]
		friend = labels[1]
	}
	if service == "" || friend == "" {
		return "", "", fmt.Errorf("%w: %q", ErrInvalidHost, hostport)
	}
	return service, friend, nil
}
