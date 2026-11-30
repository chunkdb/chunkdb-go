// Package scram implements the SCRAM-SHA-256 exchange and TLS channel binding.
package scram

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"net"
	"strconv"
	"strings"
)

const (
	channelBindingTLSExporter       = "tls-exporter"
	channelBindingTLSServerEndPoint = "tls-server-end-point"
	// tlsExporterLabel and tlsExporterBytes are the RFC 9266 exporter.
	tlsExporterLabel = "EXPORTER-Channel-Binding"
	tlsExporterBytes = 32
)

// Binding is the channel binding of one login: its type and the data
// the client-final message carries. The zero value is a login that is not
// bound.
type Binding struct {
	Kind string
	Data []byte
}

// Header is the GS2 header the client-first message starts with.
func (b Binding) Header() string {
	if b.Kind == "" {
		return "n,,"
	}
	return "p=" + b.Kind + ",,"
}

// ChannelBinding returns the binding of a login on netConn under mode. It
// reads the data from the completed TLS handshake, so it runs before HELLO;
// on an error nothing that depends on the password has been sent.
func ChannelBinding(mode string, netConn net.Conn) (Binding, error) {
	if mode == "off" {
		return Binding{}, nil
	}
	tlsConn, ok := netConn.(*tls.Conn)
	if !ok {
		if mode == "require" {
			return Binding{}, errors.New("ChannelBinding require needs a TLS connection; use a chunks:// URI or Options.TLS")
		}
		return Binding{}, nil
	}
	state := tlsConn.ConnectionState()
	if !state.HandshakeComplete {
		return Binding{}, errors.New("channel binding needs a completed TLS handshake")
	}
	if state.Version >= tls.VersionTLS13 {
		data, err := state.ExportKeyingMaterial(tlsExporterLabel, nil, tlsExporterBytes)
		if err != nil {
			return Binding{}, fmt.Errorf("tls-exporter channel binding: %w", err)
		}
		return Binding{Kind: channelBindingTLSExporter, Data: data}, nil
	}
	if len(state.PeerCertificates) == 0 {
		return Binding{}, errors.New("tls-server-end-point channel binding needs the server certificate, and the server sent none")
	}
	certificate := state.PeerCertificates[0]
	newHash := serverEndPointHash(certificate.SignatureAlgorithm)
	if newHash == nil {
		return Binding{}, fmt.Errorf("tls-server-end-point channel binding is not defined for a server certificate signed with %s; connect over TLS 1.3, or set ChannelBinding to off",
			certificate.SignatureAlgorithm.String())
	}
	digest := newHash()
	digest.Write(certificate.Raw)
	return Binding{Kind: channelBindingTLSServerEndPoint, Data: digest.Sum(nil)}, nil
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

// scramNonceBytes is the random part of the client nonce.
const scramNonceBytes = 18

// FormatVerifier computes the verifier of password with a given salt.
func FormatVerifier(password string, salt []byte, iterations int) (string, error) {
	keys, err := DeriveKeys(password, salt, iterations)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", iterations, base64.StdEncoding.EncodeToString(salt),
		base64.StdEncoding.EncodeToString(keys.StoredKey), base64.StdEncoding.EncodeToString(keys.ServerKey)), nil
}

type Keys struct {
	ClientKey []byte
	StoredKey []byte
	ServerKey []byte
}

// DeriveKeys derives the RFC 5802 keys of password: SaltedPassword is
// PBKDF2-HMAC-SHA-256, ClientKey and ServerKey are HMACs of it, StoredKey is
// SHA-256(ClientKey).
func DeriveKeys(password string, salt []byte, iterations int) (Keys, error) {
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return Keys{}, fmt.Errorf("PBKDF2: %v", err)
	}
	clientKey := HMACSHA256(salted, "Client Key")
	stored := sha256.Sum256(clientKey)
	return Keys{ClientKey: clientKey, StoredKey: stored[:], ServerKey: HMACSHA256(salted, "Server Key")}, nil
}

func HMACSHA256(key []byte, message string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(message))
	return mac.Sum(nil)
}

// NewNonce returns a random client nonce: printable and without commas.
func NewNonce() (string, error) {
	raw := make([]byte, scramNonceBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// Login is the client side of one SCRAM-SHA-256 login (RFC 5802, RFC
// 7677), bound to its TLS connection (SCRAM-SHA-256-PLUS, RFC 9266, RFC 5929)
// when binding names a channel binding type.
type Login struct {
	nonce     string
	binding   Binding
	firstBare string
}

func NewLogin(user, nonce string, binding Binding) Login {
	return Login{nonce: nonce, binding: binding, firstBare: "n=" + user + ",r=" + nonce}
}

// ClientFirst is the client-first message HELLO 3 USER carries.
func (s Login) ClientFirst() string {
	return s.binding.Header() + s.firstBare
}

// Final is the client's answer to a server-first message.
type Final struct {
	// Message is the client-final message AUTH carries.
	Message string
	// ServerSignature (v=...) is what the server must reply with to prove it
	// holds the user's verifier.
	ServerSignature string
	// Salt and Iterations are those of the user's verifier, which a verifier
	// added with ADD VERIFIER must share.
	Salt       []byte
	Iterations int
}

// ClientFinal answers the server-first message.
func (s Login) ClientFinal(password, serverFirst string) (Final, error) {
	malformed := func(why string) error {
		return &ServerFirstError{fmt.Sprintf("malformed SCRAM server-first message %q: %s", serverFirst, why)}
	}
	// r=<nonce>,s=<salt>,i=<iterations>[,<extensions>]
	parts := strings.Split(serverFirst, ",")
	if len(parts) < 3 {
		return Final{}, malformed("expected r=, s= and i=")
	}
	nonce, okNonce := strings.CutPrefix(parts[0], "r=")
	saltText, okSalt := strings.CutPrefix(parts[1], "s=")
	iterationsText, okIterations := strings.CutPrefix(parts[2], "i=")
	if !okNonce || !okSalt || !okIterations {
		return Final{}, malformed("expected r=, s= and i=")
	}
	if !strings.HasPrefix(nonce, s.nonce) || len(nonce) == len(s.nonce) {
		return Final{}, malformed("the nonce does not continue the client nonce")
	}
	salt, err := base64.StdEncoding.DecodeString(saltText)
	if err != nil || len(salt) == 0 {
		return Final{}, malformed("the salt is not base64")
	}
	iterations, err := strconv.Atoi(iterationsText)
	if err != nil || iterations <= 0 {
		return Final{}, malformed("the iteration count is not a positive integer")
	}
	// A chunkdb server issues counts in this range; a larger one would hold
	// the login in PBKDF2, which no context or deadline interrupts.
	if iterations < DefaultVerifierIterations || iterations > maxServerIterations {
		return Final{}, malformed(fmt.Sprintf("%d iterations; a chunkdb server issues %d to %d", iterations, DefaultVerifierIterations, maxServerIterations))
	}

	keys, err := DeriveKeys(password, salt, iterations)
	if err != nil {
		return Final{}, err
	}
	// c= carries the GS2 header and the channel binding data, so the proof
	// and the server signature cover the binding; unbound, it is c=biws.
	channelBinding := append([]byte(s.binding.Header()), s.binding.Data...)
	withoutProof := "c=" + base64.StdEncoding.EncodeToString(channelBinding) + ",r=" + nonce
	authMessage := s.firstBare + "," + serverFirst + "," + withoutProof
	proof := HMACSHA256(keys.StoredKey, authMessage)
	for i := range proof {
		proof[i] ^= keys.ClientKey[i]
	}
	return Final{
		Message:         withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof),
		ServerSignature: "v=" + base64.StdEncoding.EncodeToString(HMACSHA256(keys.ServerKey, authMessage)),
		Salt:            salt,
		Iterations:      iterations,
	}, nil
}

// ServerFirstError reports a malformed server-first SCRAM message.
type ServerFirstError struct{ message string }

func (e *ServerFirstError) Error() string { return e.message }
