// Package endpoint parses and validates chunkdb connection addresses.
package endpoint

import (
	"fmt"
	"net"
	"net/netip"
	neturl "net/url"
	"strconv"
	"strings"
)

const DefaultPort = 4242

// uriForm is the endpoint form that URI errors suggest.
const uriForm = "chunk://user:password@host:4242/"

// Parsed contains the endpoint components used to resolve a connection.
type Parsed struct {
	Scheme string
	Secure bool
	Host   string
	Port   int
	// User and Password are the login, percent-decoded. An empty User logs
	// in without a user, which only a server started with --auth none
	// accepts.
	User     string
	Password string
	Path     string

	OtherAddresses string
}

// Parse validates a chunkdb URI and decodes its components. Its errors never
// repeat a part of the URI: with a reserved character in the password or
// without the host, any component can hold a part of the password.
func Parse(raw string) (Parsed, error) {
	if !strings.Contains(raw, "://") {
		return Parsed{}, fmt.Errorf("invalid chunk URI: it has no scheme; add chunk:// (or chunks:// for TLS), for example %s", uriForm)
	}
	if _, rest, _ := strings.Cut(raw, "://"); strings.Contains(rest[authorityEnd(rest):], "@") {
		// A password such as 12/x would otherwise become a port and a path.
		return Parsed{}, invalidURI()
	}
	first, addresses, err := splitURIAddresses(raw)
	if err != nil {
		return Parsed{}, err
	}
	parsed, err := neturl.Parse(first)
	if err != nil {
		// The parse error repeats the raw URI, so it is not kept as the cause.
		return Parsed{}, invalidURI()
	}

	scheme := parsed.Scheme
	if scheme != "chunk" && scheme != "chunks" {
		return Parsed{}, fmt.Errorf("unsupported chunk URI scheme; use chunk:// for a plain listener or chunks:// for TLS")
	}

	host := parsed.Hostname()
	if host == "" {
		return Parsed{}, fmt.Errorf("chunk URI requires a host, for example %s", uriForm)
	}

	port := DefaultPort
	if text := parsed.Port(); text != "" {
		port, err = strconv.Atoi(text)
		if err != nil || port <= 0 || port > 65535 {
			return Parsed{}, fmt.Errorf("invalid chunk URI port; use a port from 1 to 65535, for example %s", uriForm)
		}
	}

	var user, password string
	if parsed.User != nil {
		user = parsed.User.Username()
		password, _ = parsed.User.Password()
		if user == "" {
			return Parsed{}, fmt.Errorf("chunk URI userinfo has no user; use %s, or drop the userinfo for a server started with --auth none", uriForm)
		}
	}

	path := parsed.Path
	if path == "" {
		path = "/"
	}

	return Parsed{
		Scheme:         scheme,
		Secure:         scheme == "chunks",
		Host:           host,
		Port:           port,
		User:           user,
		Password:       password,
		Path:           path,
		OtherAddresses: strings.Join(addresses, ","),
	}, nil
}

func invalidURI() error {
	return fmt.Errorf("invalid chunk URI; use the form %s and percent-encode reserved characters in the user and password", uriForm)
}

// authorityEnd returns where the path, query or fragment starts.
func authorityEnd(rest string) int {
	if end := strings.IndexAny(rest, "/?#"); end >= 0 {
		return end
	}
	return len(rest)
}

// splitURIAddresses isolates the authority, leaving commas in userinfo and
// the path alone. The normal URI parser still handles credentials and path.
func splitURIAddresses(raw string) (string, []string, error) {
	scheme, rest, _ := strings.Cut(raw, "://")
	end := authorityEnd(rest)
	authority := rest[:end]
	at := strings.LastIndexByte(authority, '@') + 1
	hosts := authority[at:]
	if !strings.Contains(hosts, ",") {
		return raw, nil, nil
	}
	addresses, err := NormalizeAddresses(strings.Split(hosts, ","))
	if err != nil {
		return "", nil, err
	}
	first, _, _ := strings.Cut(hosts, ",")
	return scheme + "://" + authority[:at] + first + rest[end:], addresses[1:], nil
}

func NormalizeAddresses(addresses []string) ([]string, error) {
	if len(addresses) == 0 {
		return nil, fmt.Errorf("Addresses must contain at least one endpoint")
	}
	normalized := make([]string, 0, len(addresses))
	seen := make(map[string]bool, len(addresses))
	for i, address := range addresses {
		u, err := neturl.Parse("chunk://" + address)
		bad := func() error {
			return fmt.Errorf("invalid address at position %d: use host[:port] or [IPv6][:port]", i+1)
		}
		if err != nil || strings.ContainsAny(address, "/?#@,\\") || u.Hostname() == "" || strings.HasSuffix(address, ":") {
			return nil, bad()
		}
		host := u.Hostname()
		if strings.HasPrefix(address, "[") {
			ip, err := netip.ParseAddr(host)
			if err != nil || !ip.Is6() || strings.Contains(ip.Zone(), ",") {
				return nil, bad()
			}
		} else if strings.ContainsAny(host, ":[]") {
			return nil, bad()
		}
		port := DefaultPort
		if u.Port() != "" {
			port, err = strconv.Atoi(u.Port())
			if err != nil || port < 1 || port > 65535 {
				return nil, bad()
			}
		}
		target := net.JoinHostPort(host, strconv.Itoa(port))
		if seen[target] {
			return nil, fmt.Errorf("duplicate address at position %d", i+1)
		}
		seen[target] = true
		normalized = append(normalized, target)
	}
	return normalized, nil
}
