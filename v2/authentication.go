package chunkdb

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"

	"github.com/chunkdb/chunkdb-go/v2/internal/scram"
)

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

// DefaultVerifierIterations is the PBKDF2 iteration count of the verifiers
// this package computes when none is configured. It is also the least a
// server accepts.
const DefaultVerifierIterations = scram.DefaultVerifierIterations

const verifierSaltBytes = 16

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

func formatVerifier(password string, salt []byte, iterations int) (string, error) {
	verifier, err := scram.FormatVerifier(password, salt, iterations)
	if err != nil {
		return "", newError(KindProtocol, PhaseRequest, "", err.Error(), nil)
	}
	return verifier, nil
}

// login runs the SCRAM-SHA-256 exchange: HELLO 3 USER with the client-first
// message, then AUTH with the client-final message. It returns the HELLO
// reply and the client's answer, whose server signature that reply must
// carry. Under [Options.ChannelBinding] the login is bound to the TLS
// connection, whose handshake dial completed; a login that fails is not tried
// again unbound.
func (c *Client) login(ctx context.Context, established *conn) (Reply, scram.Final, error) {
	binding, err := scram.ChannelBinding(string(c.opts.channelBinding), established.netConn)
	if err != nil {
		return Reply{}, scram.Final{}, newError(KindTLS, PhaseTLS, "HELLO", err.Error(), errors.Unwrap(err))
	}
	nonce, err := scram.NewNonce()
	if err != nil {
		return Reply{}, scram.Final{}, connectionErrorf("HELLO", err, "random nonce: %s", err)
	}
	exchange := scram.NewLogin(c.opts.uri.User, nonce, binding)
	statement, params := helloOptions("HELLO 3 USER "+c.opts.uri.User+" $1", [][]byte{[]byte(exchange.ClientFirst())}, c.opts.sessionOptions)
	reply, err := c.execOn(ctx, established, "HELLO", statement, params)
	if err != nil {
		return Reply{}, scram.Final{}, c.helloError(err)
	}
	serverFirst, ok := strings.CutPrefix(reply.Text, "SCRAM ")
	if reply.Kind != ReplySimple || !ok {
		return Reply{}, scram.Final{}, protocolErrorf("HELLO", "expected +SCRAM <server-first message>, got a reply of kind %d %q",
			reply.Kind, reply.Text)
	}
	c.loginMu.Lock()
	password := c.opts.uri.Password
	c.loginMu.Unlock()
	answer, err := exchange.ClientFinal(password, serverFirst)
	if err != nil {
		if _, malformed := err.(*scram.ServerFirstError); malformed {
			return Reply{}, scram.Final{}, newError(KindProtocol, PhaseProtocol, "HELLO", err.Error(), nil)
		}
		return Reply{}, scram.Final{}, newError(KindProtocol, PhaseRequest, "HELLO", err.Error(), nil)
	}
	reply, err = c.execOn(ctx, established, "AUTH", "AUTH $1", [][]byte{[]byte(answer.Message)})
	if err != nil {
		return Reply{}, scram.Final{}, err
	}
	return reply, answer, nil
}
