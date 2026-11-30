package scram

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"net"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestServerEndPointHash(t *testing.T) {
	for algorithm, want := range map[x509.SignatureAlgorithm]int{
		x509.MD5WithRSA: sha256.Size, x509.SHA1WithRSA: sha256.Size, x509.ECDSAWithSHA1: sha256.Size, x509.DSAWithSHA1: sha256.Size,
		x509.SHA256WithRSA: sha256.Size, x509.SHA256WithRSAPSS: sha256.Size, x509.ECDSAWithSHA256: sha256.Size,
		x509.SHA384WithRSA: sha512.Size384, x509.SHA384WithRSAPSS: sha512.Size384, x509.ECDSAWithSHA384: sha512.Size384,
		x509.SHA512WithRSA: sha512.Size, x509.SHA512WithRSAPSS: sha512.Size, x509.ECDSAWithSHA512: sha512.Size,
		x509.PureEd25519: 0, x509.MD2WithRSA: 0, x509.UnknownSignatureAlgorithm: 0,
	} {
		newHash := serverEndPointHash(algorithm)
		if got := 0; newHash != nil {
			got = newHash().Size()
			if got != want {
				t.Fatalf("%s: got a %d-byte hash, want %d", algorithm, got, want)
			}
		} else if want != 0 {
			t.Fatalf("%s: got no hash, want %d bytes", algorithm, want)
		}
	}
}

// tlsPair runs a TLS handshake between a client trusting caPEM and a server
// with certificate, capped at maxVersion, and returns both ends.
func tlsPair(t *testing.T, certificate tls.Certificate, caPEM []byte, maxVersion uint16) (client, server *tls.Conn) {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{certificate}, MaxVersion: maxVersion})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	accepted := make(chan *tls.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			accepted <- nil
			return
		}
		serverConn := conn.(*tls.Conn)
		_ = serverConn.Handshake()
		accepted <- serverConn
	}()
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(caPEM)
	client, err = tls.Dial("tcp", listener.Addr().String(), &tls.Config{RootCAs: roots})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	server = <-accepted
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	return client, server
}

func TestChannelBindingOf(t *testing.T) {
	certificate, caPEM := testfixture.EcdsaCertificate(t)

	t.Run("TLS 1.3 uses tls-exporter", func(t *testing.T) {
		client, server := tlsPair(t, certificate, caPEM, tls.VersionTLS13)
		binding, err := ChannelBinding("auto", client)
		if err != nil {
			t.Fatalf("channelBindingOf: %v", err)
		}
		state := server.ConnectionState()
		want, _ := state.ExportKeyingMaterial("EXPORTER-Channel-Binding", nil, 32)
		if binding.Kind != "tls-exporter" || binding.Header() != "p=tls-exporter,," || !bytes.Equal(binding.Data, want) {
			t.Fatalf("got %s %x, want tls-exporter %x", binding.Kind, binding.Data, want)
		}
		if required, err := ChannelBinding("require", client); err != nil || !bytes.Equal(required.Data, want) {
			t.Fatalf("require: got %x, %v", required.Data, err)
		}
	})

	t.Run("TLS 1.2 uses tls-server-end-point", func(t *testing.T) {
		client, _ := tlsPair(t, certificate, caPEM, tls.VersionTLS12)
		binding, err := ChannelBinding("auto", client)
		if err != nil {
			t.Fatalf("channelBindingOf: %v", err)
		}
		want := sha256.Sum256(certificate.Certificate[0])
		if binding.Kind != "tls-server-end-point" || binding.Header() != "p=tls-server-end-point,," || !bytes.Equal(binding.Data, want[:]) {
			t.Fatalf("got %s %x, want tls-server-end-point %x", binding.Kind, binding.Data, want)
		}
	})

	t.Run("off and plain TCP are not bound", func(t *testing.T) {
		client, _ := tlsPair(t, certificate, caPEM, tls.VersionTLS13)
		plain, other := net.Pipe()
		t.Cleanup(func() { _ = plain.Close(); _ = other.Close() })
		for _, check := range []struct {
			mode string
			conn net.Conn
		}{{"off", client}, {"auto", plain}, {"off", plain}} {
			if binding, err := ChannelBinding(check.mode, check.conn); err != nil || binding.Kind != "" || binding.Header() != "n,," {
				t.Fatalf("%s: got %+v, %v, want n,,", check.mode, binding, err)
			}
		}
		if _, err := ChannelBinding("require", plain); err == nil {
			t.Fatalf("require over plain TCP: got %v, want ErrTLS", err)
		}
	})

	t.Run("Ed25519 on TLS 1.2 has no tls-server-end-point", func(t *testing.T) {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("generate key: %v", err)
		}
		edCertificate, edPEM := testfixture.TestCertificate(t, key)
		client, _ := tlsPair(t, edCertificate, edPEM, tls.VersionTLS12)
		_, err = ChannelBinding("auto", client)
		if err == nil || !strings.Contains(err.Error(), "TLS 1.3") || !strings.Contains(err.Error(), "ChannelBinding to off") {
			t.Fatalf("got %v, want an ErrTLS naming TLS 1.3 and turning channel binding off", err)
		}
		if binding, err := ChannelBinding("off", client); err != nil || binding.Kind != "" {
			t.Fatalf("off: got %+v, %v", binding, err)
		}
	})
}

// The SCRAM-SHA-256 example of RFC 7677, section 3.
const (
	rfcUser        = "user"
	rfcPassword    = "pencil"
	rfcClientNonce = "rOprNGfwEbeRWgbNEkqO"
	rfcServerFirst = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
	rfcClientFinal = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	rfcSignature   = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
)

func TestScramRFC7677(t *testing.T) {
	login := NewLogin(rfcUser, rfcClientNonce, Binding{})
	if got := login.ClientFirst(); got != "n,,n=user,r=rOprNGfwEbeRWgbNEkqO" {
		t.Fatalf("got client-first %q", got)
	}
	answer, err := login.ClientFinal(rfcPassword, rfcServerFirst)
	final, signature := answer.Message, answer.ServerSignature
	if err != nil {
		t.Fatalf("clientFinal: %v", err)
	}
	if final != rfcClientFinal {
		t.Fatalf("got client-final %q, want %q", final, rfcClientFinal)
	}
	if signature != rfcSignature {
		t.Fatalf("got server signature %q, want %q", signature, rfcSignature)
	}
	// The verifier parameters a rotation reuses are those of the server-first.
	if salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ=="); !bytes.Equal(answer.Salt, salt) || answer.Iterations != 4096 {
		t.Fatalf("got salt %x and %d iterations", answer.Salt, answer.Iterations)
	}

	// Another password gives another proof.
	if other, err := login.ClientFinal("pencil2", rfcServerFirst); err != nil || other.Message == rfcClientFinal {
		t.Fatalf("got %q, %v", other.Message, err)
	}
}

func TestScramRejectsBadServerFirst(t *testing.T) {
	login := NewLogin(rfcUser, rfcClientNonce, Binding{})
	for name, serverFirst := range map[string]string{
		"empty":            "",
		"missing parts":    "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==",
		"reordered":        "s=W22ZaJ0SNY7soEsUEjb6gQ==,r=rOprNGfwEbeRWgbNEkqOabc,i=4096",
		"foreign nonce":    "r=abc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
		"unchanged nonce":  "r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
		"bad salt":         "r=rOprNGfwEbeRWgbNEkqOabc,s=***,i=4096",
		"empty salt":       "r=rOprNGfwEbeRWgbNEkqOabc,s=,i=4096",
		"bad iterations":   "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=x",
		"too few rounds":   "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4095",
		"too many rounds":  "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=1000001",
		"huge rounds":      "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4294967296",
		"negative rounds":  "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=-4096",
		"mandatory extras": "m=ext,r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := login.ClientFinal(rfcPassword, serverFirst); !errors.As(err, new(*ServerFirstError)) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
		})
	}
}

func TestScramNonce(t *testing.T) {
	first, err := NewNonce()
	if err != nil {
		t.Fatalf("newScramNonce: %v", err)
	}
	second, _ := NewNonce()
	raw, err := base64.StdEncoding.DecodeString(first)
	if err != nil || len(raw) < 18 || first == second || strings.Contains(first, ",") {
		t.Fatalf("got nonces %q and %q", first, second)
	}
}

var verifierPattern = regexp.MustCompile(`^SCRAM-SHA-256\$(\d+):([A-Za-z0-9+/=]+)\$([A-Za-z0-9+/=]+):([A-Za-z0-9+/=]+)$`)

// parseVerifier splits a verifier into its iterations, salt, StoredKey and
// ServerKey.
func parseVerifier(t *testing.T, verifier string) (int, []byte, []byte, []byte) {
	t.Helper()
	parts := verifierPattern.FindStringSubmatch(verifier)
	if parts == nil {
		t.Fatalf("verifier %q is not SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>", verifier)
	}
	iterations, _ := strconv.Atoi(parts[1])
	decoded := make([][]byte, 3)
	for i, part := range parts[2:] {
		var err error
		if decoded[i], err = base64.StdEncoding.DecodeString(part); err != nil {
			t.Fatalf("verifier part %q: %v", part, err)
		}
	}
	return iterations, decoded[0], decoded[1], decoded[2]
}

// A verifier holds what the server needs to check the RFC 7677 login: the
// StoredKey recovers the proof's ClientKey and the ServerKey signs.
func TestVerifierChecksRFC7677Login(t *testing.T) {
	salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	verifier, err := FormatVerifier(rfcPassword, salt, 4096)
	if err != nil {
		t.Fatalf("formatVerifier: %v", err)
	}
	iterations, gotSalt, storedKey, serverKey := parseVerifier(t, verifier)
	if iterations != 4096 || !bytes.Equal(gotSalt, salt) {
		t.Fatalf("got %d iterations and salt %x", iterations, gotSalt)
	}

	withoutProof, proofText, _ := strings.Cut(rfcClientFinal, ",p=")
	proof, _ := base64.StdEncoding.DecodeString(proofText)
	authMessage := "n=user,r=" + rfcClientNonce + "," + rfcServerFirst + "," + withoutProof
	clientKey := HMACSHA256(storedKey, authMessage)
	for i := range clientKey {
		clientKey[i] ^= proof[i]
	}
	if got := sha256.Sum256(clientKey); !bytes.Equal(got[:], storedKey) {
		t.Fatal("the StoredKey does not check the RFC 7677 proof")
	}
	if got := "v=" + base64.StdEncoding.EncodeToString(HMACSHA256(serverKey, authMessage)); got != rfcSignature {
		t.Fatalf("the ServerKey signs %q, want %q", got, rfcSignature)
	}
}
