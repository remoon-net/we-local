package gateway

import (
	"errors"
	"fmt"
	"net"
	"strings"
)

// DefaultDomain is the logical suffix used in <service>.<friend>.<domain>.
const DefaultDomain = "well.localhost"

var (
	// ErrInvalidHost reports a host that does not match <service>.<friend>.<domain>.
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
	if len(labels) != len(domainLabels)+2 {
		return "", "", fmt.Errorf("%w: %q", ErrInvalidHost, hostport)
	}
	for i, label := range domainLabels {
		if labels[len(labels)-len(domainLabels)+i] != label {
			return "", "", fmt.Errorf("%w: %q", ErrInvalidHost, hostport)
		}
	}
	service = labels[0]
	friend = labels[1]
	if service == "" || friend == "" {
		return "", "", fmt.Errorf("%w: %q", ErrInvalidHost, hostport)
	}
	return service, friend, nil
}
