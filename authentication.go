package chunkdb

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"hash"
	"net"
	"net/netip"
	neturl "net/url"
	"strconv"
	"strings"
)

// uriForm is the endpoint form that URI errors suggest.
const uriForm = "chunk://user:password@host:4242/"

// URI is a parsed chunk:// or chunks:// endpoint.
type URI struct {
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

	// Keep URI comparable for callers that compare resolved endpoints.
	otherAddresses string
}

// ParseURI parses a chunk:// or chunks:// target, for example
// chunk://user:password@host:4242/table. Separate several addresses with
// commas. Each port defaults to [DefaultPort]. The user and password are
// taken from the userinfo component, where %XX escapes let them hold ':',
// '@' or '/'.
func ParseURI(raw string) (URI, error) {
	if !strings.Contains(raw, "://") {
		return URI{}, connectionErrorf("", nil, "invalid chunk URI: %s has no scheme; add chunk:// (or chunks:// for TLS), for example %s", redactURI(raw), uriForm)
	}
	first, addresses, err := splitURIAddresses(raw)
	if err != nil {
		return URI{}, err
	}
	parsed, err := neturl.Parse(first)
	if err != nil {
		// The parse error repeats the raw URI, so it is not kept as the cause.
		return URI{}, connectionErrorf("", nil, "invalid chunk URI: %s; use the form %s and percent-encode reserved characters in the user and password", redactURI(raw), uriForm)
	}

	scheme := parsed.Scheme
	if scheme != "chunk" && scheme != "chunks" {
		return URI{}, connectionErrorf("", nil, "unsupported chunk URI scheme: %s; use chunk:// for a plain listener or chunks:// for TLS", scheme)
	}

	host := parsed.Hostname()
	if host == "" {
		return URI{}, connectionErrorf("", nil, "chunk URI requires a host, for example %s", uriForm)
	}

	port := DefaultPort
	if text := parsed.Port(); text != "" {
		port, err = strconv.Atoi(text)
		if err != nil || port <= 0 || port > 65535 {
			return URI{}, connectionErrorf("", nil, "invalid chunk URI port: %s; use a port from 1 to 65535, for example %s", text, uriForm)
		}
	}

	var user, password string
	if parsed.User != nil {
		user = parsed.User.Username()
		password, _ = parsed.User.Password()
		if user == "" {
			return URI{}, connectionErrorf("", nil, "chunk URI userinfo has no user; use %s, or drop the userinfo for a server started with --auth none", uriForm)
		}
	}

	path := parsed.Path
	if path == "" {
		path = "/"
	}

	return URI{
		Scheme:         scheme,
		Secure:         scheme == "chunks",
		Host:           host,
		Port:           port,
		User:           user,
		Password:       password,
		Path:           path,
		otherAddresses: strings.Join(addresses, ","),
	}, nil
}

// String formats the URI. The user and password, when present, are
// percent-encoded into the userinfo component.
func (u URI) String() string {
	scheme := u.Scheme
	if u.Secure {
		scheme = "chunks"
	}
	if scheme == "" {
		scheme = "chunk"
	}

	auth := ""
	switch {
	case u.Password != "":
		auth = neturl.UserPassword(u.User, u.Password).String() + "@"
	case u.User != "":
		auth = neturl.User(u.User).String() + "@"
	}

	address := u.Address()
	if u.otherAddresses != "" {
		address += "," + u.otherAddresses
		address = strings.ReplaceAll(address, "%", "%25")
	}

	path := u.Path
	if path == "" {
		path = "/"
	}

	return scheme + "://" + auth + address + path
}

// Table reports the table the path names: "terrain" for /terrain, empty for
// / (no table is selected). A path with more than one
// segment is an error.
func (u URI) Table() (string, error) {
	return TableFromPath(u.Path)
}

// TableFromPath is [URI.Table] for a bare path.
func TableFromPath(path string) (string, error) {
	name := strings.TrimPrefix(path, "/")
	if strings.Contains(name, "/") {
		return "", connectionErrorf("", nil, "chunk URI path must name one table: %s", path)
	}
	return name, nil
}

// Address returns the first configured host:port dial target.
func (u URI) Address() string {
	return net.JoinHostPort(u.Host, strconv.Itoa(u.Port))
}

// Addresses returns the configured host:port targets in discovery order.
func (u URI) Addresses() []string {
	if u.otherAddresses == "" {
		return []string{u.Address()}
	}
	return append([]string{u.Address()}, strings.Split(u.otherAddresses, ",")...)
}

// setAddresses takes normalized, nonempty host:port targets.
func (u *URI) setAddresses(addresses []string) {
	host, port, _ := net.SplitHostPort(addresses[0])
	u.Host = host
	u.Port, _ = strconv.Atoi(port)
	u.otherAddresses = strings.Join(addresses[1:], ",")
}

// splitURIAddresses isolates the authority, leaving commas in userinfo and
// the path alone. The normal URI parser still handles credentials and path.
func splitURIAddresses(raw string) (string, []string, error) {
	scheme, rest, _ := strings.Cut(raw, "://")
	end := strings.IndexAny(rest, "/?#")
	if end < 0 {
		end = len(rest)
	}
	authority := rest[:end]
	at := strings.LastIndexByte(authority, '@') + 1
	hosts := authority[at:]
	if !strings.Contains(hosts, ",") {
		return raw, nil, nil
	}
	addresses, err := normalizeAddresses(strings.Split(hosts, ","))
	if err != nil {
		return "", nil, err
	}
	first, _, _ := strings.Cut(hosts, ",")
	return scheme + "://" + authority[:at] + first + rest[end:], addresses[1:], nil
}

func normalizeAddresses(addresses []string) ([]string, error) {
	if len(addresses) == 0 {
		return nil, connectionErrorf("", nil, "Addresses must contain at least one endpoint")
	}
	normalized := make([]string, 0, len(addresses))
	seen := make(map[string]bool, len(addresses))
	for i, address := range addresses {
		u, err := neturl.Parse("chunk://" + address)
		bad := func() error {
			return connectionErrorf("", nil, "invalid address at position %d: use host[:port] or [IPv6][:port]", i+1)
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
			return nil, connectionErrorf("", nil, "duplicate address at position %d", i+1)
		}
		seen[target] = true
		normalized = append(normalized, target)
	}
	return normalized, nil
}

// redactURI replaces the password in raw with xxxxx, so that an error can
// show the URI. Everything before the last '@' is taken as the userinfo.
func redactURI(raw string) string {
	prefix, rest := "", raw
	if i := strings.Index(raw, "://"); i >= 0 {
		prefix, rest = raw[:i+3], raw[i+3:]
	}
	at := strings.LastIndex(rest, "@")
	if at < 0 {
		return raw
	}
	user, _, hasPassword := strings.Cut(rest[:at], ":")
	if !hasPassword {
		return raw
	}
	return prefix + user + ":xxxxx" + rest[at:]
}

// ChannelBinding is how a login made over TLS is bound to its connection
// (SCRAM-SHA-256-PLUS). The proof of a bound login covers the TLS connection
// the client sees, so the login fails when something between the client and
// the server ends TLS, even when the client accepted that party's
// certificate.
type ChannelBinding string

const (
	// ChannelBindingAuto binds every login made over TLS, with tls-exporter
	// on TLS 1.3 and tls-server-end-point on TLS 1.2. A login over plain TCP
	// is not bound. The empty value means the same.
	ChannelBindingAuto ChannelBinding = "auto"
	// ChannelBindingOff never binds a login. Use it when TLS ends at a load
	// balancer or proxy in front of the server.
	ChannelBindingOff ChannelBinding = "off"
	// ChannelBindingRequire binds like [ChannelBindingAuto] and refuses a
	// connection whose login cannot be bound: a client without TLS or without
	// a user fails before it connects.
	ChannelBindingRequire ChannelBinding = "require"
)

const (
	channelBindingTLSExporter       = "tls-exporter"
	channelBindingTLSServerEndPoint = "tls-server-end-point"
	// tlsExporterLabel and tlsExporterBytes are the RFC 9266 exporter.
	tlsExporterLabel = "EXPORTER-Channel-Binding"
	tlsExporterBytes = 32
)

// scramBinding is the channel binding of one login: its type and the data
// the client-final message carries. The zero value is a login that is not
// bound.
type scramBinding struct {
	kind string
	data []byte
}

// header is the GS2 header the client-first message starts with.
func (b scramBinding) header() string {
	if b.kind == "" {
		return "n,,"
	}
	return "p=" + b.kind + ",,"
}

// channelBindingOf returns the binding of a login on netConn under mode. It
// reads the data from the completed TLS handshake, so it runs before HELLO;
// on an error nothing that depends on the password has been sent.
func channelBindingOf(mode ChannelBinding, netConn net.Conn) (scramBinding, error) {
	if mode == ChannelBindingOff {
		return scramBinding{}, nil
	}
	tlsConn, ok := netConn.(*tls.Conn)
	if !ok {
		if mode == ChannelBindingRequire {
			return scramBinding{}, newError(KindTLS, PhaseTLS, "HELLO",
				"ChannelBinding require needs a TLS connection; use a chunks:// URI or Options.TLS", nil)
		}
		return scramBinding{}, nil
	}
	state := tlsConn.ConnectionState()
	if !state.HandshakeComplete {
		return scramBinding{}, newError(KindTLS, PhaseTLS, "HELLO", "channel binding needs a completed TLS handshake", nil)
	}
	if state.Version >= tls.VersionTLS13 {
		data, err := state.ExportKeyingMaterial(tlsExporterLabel, nil, tlsExporterBytes)
		if err != nil {
			return scramBinding{}, newError(KindTLS, PhaseTLS, "HELLO", "tls-exporter channel binding: "+err.Error(), err)
		}
		return scramBinding{kind: channelBindingTLSExporter, data: data}, nil
	}
	if len(state.PeerCertificates) == 0 {
		return scramBinding{}, newError(KindTLS, PhaseTLS, "HELLO",
			"tls-server-end-point channel binding needs the server certificate, and the server sent none", nil)
	}
	certificate := state.PeerCertificates[0]
	newHash := serverEndPointHash(certificate.SignatureAlgorithm)
	if newHash == nil {
		return scramBinding{}, newError(KindTLS, PhaseTLS, "HELLO",
			"tls-server-end-point channel binding is not defined for a server certificate signed with "+
				certificate.SignatureAlgorithm.String()+"; connect over TLS 1.3, or set ChannelBinding to off", nil)
	}
	digest := newHash()
	digest.Write(certificate.Raw)
	return scramBinding{kind: channelBindingTLSServerEndPoint, data: digest.Sum(nil)}, nil
}

// serverEndPointHash is the hash of tls-server-end-point (RFC 5929 section
// 4.1) for a certificate signed with algorithm: the hash of the signature
// algorithm, SHA-256 in place of MD5 and SHA-1. It is nil for an algorithm
// without a single hash, such as Ed25519.
func serverEndPointHash(algorithm x509.SignatureAlgorithm) func() hash.Hash {
	switch algorithm {
	case x509.MD5WithRSA, x509.SHA1WithRSA, x509.DSAWithSHA1, x509.ECDSAWithSHA1,
		x509.SHA256WithRSA, x509.SHA256WithRSAPSS, x509.DSAWithSHA256, x509.ECDSAWithSHA256:
		return sha256.New
	case x509.SHA384WithRSA, x509.SHA384WithRSAPSS, x509.ECDSAWithSHA384:
		return sha512.New384
	case x509.SHA512WithRSA, x509.SHA512WithRSAPSS, x509.ECDSAWithSHA512:
		return sha512.New
	default:
		return nil
	}
}

// DefaultVerifierIterations is the PBKDF2 iteration count of the verifiers
// this package computes when none is configured. It is also the least a
// server accepts.
const DefaultVerifierIterations = 4096

// maxServerIterations is the most PBKDF2 iterations a chunkdb server issues
// in a login.
const maxServerIterations = 1000000

const (
	// verifierSaltBytes is the size of the random salt of a new verifier.
	verifierSaltBytes = 16
	// scramNonceBytes is the random part of the client nonce.
	scramNonceBytes = 18
)

// ComputeVerifier computes the SCRAM-SHA-256 verifier of password, with a new
// random 16-byte salt and iterations PBKDF2 iterations (0 means
// [DefaultVerifierIterations]; fewer are refused). The result has the form
// SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey> with base64 parts,
// which CREATE USER ... VERIFIER and ALTER USER ... VERIFIER take as a
// parameter. The password itself cannot be recovered from it.
func ComputeVerifier(password string, iterations int) (string, error) {
	if iterations == 0 {
		iterations = DefaultVerifierIterations
	}
	if iterations < DefaultVerifierIterations {
		return "", requestErrorf("", "a verifier needs at least %d iterations, got %d", DefaultVerifierIterations, iterations)
	}
	salt := make([]byte, verifierSaltBytes)
	if _, err := rand.Read(salt); err != nil {
		return "", requestErrorf("", "random salt: %v", err)
	}
	return formatVerifier(password, salt, iterations)
}

// formatVerifier computes the verifier of password with a given salt.
func formatVerifier(password string, salt []byte, iterations int) (string, error) {
	keys, err := deriveScramKeys(password, salt, iterations)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", iterations, base64.StdEncoding.EncodeToString(salt),
		base64.StdEncoding.EncodeToString(keys.storedKey), base64.StdEncoding.EncodeToString(keys.serverKey)), nil
}

type scramKeys struct {
	clientKey []byte
	storedKey []byte
	serverKey []byte
}

// deriveScramKeys derives the RFC 5802 keys of password: SaltedPassword is
// PBKDF2-HMAC-SHA-256, ClientKey and ServerKey are HMACs of it, StoredKey is
// SHA-256(ClientKey).
func deriveScramKeys(password string, salt []byte, iterations int) (scramKeys, error) {
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return scramKeys{}, requestErrorf("", "PBKDF2: %v", err)
	}
	clientKey := hmacSHA256(salted, "Client Key")
	stored := sha256.Sum256(clientKey)
	return scramKeys{clientKey: clientKey, storedKey: stored[:], serverKey: hmacSHA256(salted, "Server Key")}, nil
}

func hmacSHA256(key []byte, message string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(message))
	return mac.Sum(nil)
}

// newScramNonce returns a random client nonce: printable and without commas.
func newScramNonce() (string, error) {
	raw := make([]byte, scramNonceBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", connectionErrorf("HELLO", err, "random nonce: %s", err)
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// scramLogin is the client side of one SCRAM-SHA-256 login (RFC 5802, RFC
// 7677), bound to its TLS connection (SCRAM-SHA-256-PLUS, RFC 9266, RFC 5929)
// when binding names a channel binding type.
type scramLogin struct {
	nonce     string
	binding   scramBinding
	firstBare string
}

func newScramLogin(user, nonce string, binding scramBinding) scramLogin {
	return scramLogin{nonce: nonce, binding: binding, firstBare: "n=" + user + ",r=" + nonce}
}

// clientFirst is the client-first message HELLO 3 USER carries.
func (s scramLogin) clientFirst() string {
	return s.binding.header() + s.firstBare
}

// scramFinal is the client's answer to a server-first message.
type scramFinal struct {
	// message is the client-final message AUTH carries.
	message string
	// serverSignature (v=...) is what the server must reply with to prove it
	// holds the user's verifier.
	serverSignature string
	// salt and iterations are those of the user's verifier, which a verifier
	// added with ADD VERIFIER must share.
	salt       []byte
	iterations int
}

// clientFinal answers the server-first message.
func (s scramLogin) clientFinal(password, serverFirst string) (scramFinal, error) {
	malformed := func(why string) error {
		return protocolErrorf("HELLO", "malformed SCRAM server-first message %q: %s", serverFirst, why)
	}
	// r=<nonce>,s=<salt>,i=<iterations>[,<extensions>]
	parts := strings.Split(serverFirst, ",")
	if len(parts) < 3 {
		return scramFinal{}, malformed("expected r=, s= and i=")
	}
	nonce, okNonce := strings.CutPrefix(parts[0], "r=")
	saltText, okSalt := strings.CutPrefix(parts[1], "s=")
	iterationsText, okIterations := strings.CutPrefix(parts[2], "i=")
	if !okNonce || !okSalt || !okIterations {
		return scramFinal{}, malformed("expected r=, s= and i=")
	}
	if !strings.HasPrefix(nonce, s.nonce) || len(nonce) == len(s.nonce) {
		return scramFinal{}, malformed("the nonce does not continue the client nonce")
	}
	salt, err := base64.StdEncoding.DecodeString(saltText)
	if err != nil || len(salt) == 0 {
		return scramFinal{}, malformed("the salt is not base64")
	}
	iterations, err := strconv.Atoi(iterationsText)
	if err != nil || iterations <= 0 {
		return scramFinal{}, malformed("the iteration count is not a positive integer")
	}
	// A chunkdb server issues counts in this range; a larger one would hold
	// the login in PBKDF2, which no context or deadline interrupts.
	if iterations < DefaultVerifierIterations || iterations > maxServerIterations {
		return scramFinal{}, malformed(fmt.Sprintf("%d iterations; a chunkdb server issues %d to %d", iterations, DefaultVerifierIterations, maxServerIterations))
	}

	keys, err := deriveScramKeys(password, salt, iterations)
	if err != nil {
		return scramFinal{}, annotate("HELLO", err)
	}
	// c= carries the GS2 header and the channel binding data, so the proof
	// and the server signature cover the binding; unbound, it is c=biws.
	channelBinding := append([]byte(s.binding.header()), s.binding.data...)
	withoutProof := "c=" + base64.StdEncoding.EncodeToString(channelBinding) + ",r=" + nonce
	authMessage := s.firstBare + "," + serverFirst + "," + withoutProof
	proof := hmacSHA256(keys.storedKey, authMessage)
	for i := range proof {
		proof[i] ^= keys.clientKey[i]
	}
	return scramFinal{
		message:         withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof),
		serverSignature: "v=" + base64.StdEncoding.EncodeToString(hmacSHA256(keys.serverKey, authMessage)),
		salt:            salt,
		iterations:      iterations,
	}, nil
}
