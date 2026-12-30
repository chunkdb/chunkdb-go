package chunkdb_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestClientLogin(t *testing.T) {
	login := &fakeserver.Login{User: "bot", Password: "p@ss:word/1"}
	server := fakeserver.New(t, login.Handler(fakeserver.GenericHandler))
	// %XX escapes in the URI.
	client := newTestClient(t, server, func(o *Options) { o.URI = server.URI("bot:p%40ss%3Aword%2F1") })

	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	commands := server.Commands()
	if want := []string{"HELLO 3 USER bot $1", "AUTH $1", "PING"}; !slices.Equal(commands, want) {
		t.Fatalf("got statements %q, want %q", commands, want)
	}
	first, final := string(server.ParamsAt(0)[0]), string(server.ParamsAt(1)[0])
	nonce, ok := strings.CutPrefix(first, "n,,n=bot,r=")
	if raw, err := base64.StdEncoding.DecodeString(nonce); !ok || err != nil || len(raw) < 18 {
		t.Fatalf("got client-first %q, want n,,n=bot,r=<base64 of at least 18 bytes>", first)
	}
	if !strings.HasPrefix(final, "c=biws,r="+nonce+fakeserver.Nonce+",p=") {
		t.Fatalf("got client-final %q", final)
	}
	if info := client.ServerInfo(); info == nil || !strings.HasPrefix(info.ServerSignature, "v=") {
		t.Fatalf("got ServerInfo %+v, want the server signature", info)
	}

	// The options win over the URI, and every connection logs in afresh.
	other := newTestClient(t, server, func(o *Options) {
		o.URI = server.URI("someone:else")
		o.User, o.Password = "bot", "p@ss:word/1"
	})
	if err := other.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestClientLoginRefusesWrongServerSignature(t *testing.T) {
	login := &fakeserver.Login{User: "bot", Password: "secret", Tamper: true}
	server := fakeserver.New(t, login.Handler(fakeserver.GenericHandler))

	_, err := Connect(t.Context(), Options{URI: server.URI("bot:secret")})
	if !errors.Is(err, ErrConnection) || errors.Is(err, ErrAuth) || errors.Is(err, ErrServer) {
		t.Fatalf("got %v, want ErrConnection only", err)
	}
	if !strings.Contains(err.Error(), "could not prove it knows the password") {
		t.Fatalf("got %q", err)
	}
	var typed *Error
	if !errors.As(err, &typed) || typed.Phase != PhaseAuth || typed.Command != "HELLO" {
		t.Fatalf("got %+v, want phase auth of HELLO", typed)
	}
	waitForFinishedConns(t, server, 1)
}

func TestClientLoginRejectsBadServerFirst(t *testing.T) {
	// Each case builds the reply to HELLO 3 USER from the client nonce.
	cases := map[string]func(nonce string) string{
		"not SCRAM":         func(string) string { return "+OK\r\n" },
		"a map":             func(string) string { return fakeserver.HelloReply },
		"foreign nonce":     func(string) string { return "+SCRAM r=other,s=c2FsdA==,i=4096\r\n" },
		"the client nonce":  func(nonce string) string { return "+SCRAM r=" + nonce + ",s=c2FsdA==,i=4096\r\n" },
		"bad salt":          func(nonce string) string { return "+SCRAM r=" + nonce + "x,s=!!,i=4096\r\n" },
		"too few rounds":    func(nonce string) string { return "+SCRAM r=" + nonce + "x,s=c2FsdA==,i=1000\r\n" },
		"no iteration part": func(nonce string) string { return "+SCRAM r=" + nonce + "x,s=c2FsdA==\r\n" },
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, _ string) {
				fakeserver.WriteRaw(conn, reply(strings.TrimPrefix(string(s.ParamsOf(conn)[0]), "n,,n=bot,r=")))
			})
			_, err := Connect(t.Context(), Options{URI: server.URI("bot:secret")})
			if !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
			if got := server.Commands(); len(got) != 1 {
				t.Fatalf("got %q, want HELLO alone and no AUTH", got)
			}
			waitForFinishedConns(t, server, 1)
		})
	}
}

func TestClientBoundLogin(t *testing.T) {
	certificate, caPEM := testfixture.EcdsaCertificate(t)
	cases := []struct {
		name       string
		maxVersion uint16
		mode       ChannelBinding
		header     string
	}{
		{"TLS 1.3", tls.VersionTLS13, "", "p=tls-exporter,,"},
		{"TLS 1.2", tls.VersionTLS12, ChannelBindingRequire, "p=tls-server-end-point,,"},
		{"off", tls.VersionTLS13, ChannelBindingOff, "n,,"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			login := &fakeserver.Login{User: "bot", Password: "secret", Certificate: certificate.Certificate[0]}
			server := fakeserver.NewTLS(t, &tls.Config{Certificates: []tls.Certificate{certificate}, MaxVersion: testCase.maxVersion},
				login.Handler(fakeserver.GenericHandler))
			client := newTestClient(t, server, func(o *Options) {
				o.URI, o.TLS, o.CA, o.ChannelBinding = server.URI("bot:secret"), true, caPEM, testCase.mode
			})
			if err := client.Ping(t.Context()); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			first, final := string(server.ParamsAt(0)[0]), string(server.ParamsAt(1)[0])
			if !strings.HasPrefix(first, testCase.header+"n=bot,r=") {
				t.Fatalf("got client-first %q, want %s", first, testCase.header)
			}
			if testCase.header == "n,," && !strings.HasPrefix(final, "c=biws,") {
				t.Fatalf("got client-final %q, want c=biws", final)
			}
		})
	}

	// No tls-server-end-point for an Ed25519 certificate on TLS 1.2: the
	// client sends nothing and does not fall back to an unbound login.
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	edCertificate, edPEM := testfixture.TestCertificate(t, key)
	server := fakeserver.NewTLS(t, &tls.Config{Certificates: []tls.Certificate{edCertificate}, MaxVersion: tls.VersionTLS12},
		(&fakeserver.Login{User: "bot", Password: "secret"}).Handler(fakeserver.GenericHandler))
	_, err = Connect(t.Context(), Options{URI: server.URI("bot:secret"), TLS: true, CA: edPEM, ConnectTimeout: 2 * time.Second})
	if !errors.Is(err, ErrTLS) || !strings.Contains(err.Error(), "TLS 1.3") {
		t.Fatalf("got %v, want ErrTLS naming TLS 1.3", err)
	}
	if got := server.Commands(); len(got) != 0 {
		t.Fatalf("got statements %q, want none", got)
	}
	waitForFinishedConns(t, server, 1)
}

func TestComputeVerifier(t *testing.T) {
	verifier, err := ComputeVerifier("pencil", 0)
	if err != nil {
		t.Fatalf("ComputeVerifier: %v", err)
	}
	iterations, salt, storedKey, serverKey := testfixture.ParseVerifier(t, verifier)
	if iterations != DefaultVerifierIterations || len(salt) != 16 || len(storedKey) != 32 || len(serverKey) != 32 {
		t.Fatalf("got %d iterations, a %d-byte salt and keys of %d and %d bytes", iterations, len(salt), len(storedKey), len(serverKey))
	}
	again, _ := ComputeVerifier("pencil", 0)
	if again == verifier {
		t.Fatal("two verifiers share a salt")
	}

	if verifier, err := ComputeVerifier("pencil", 10000); err != nil || !strings.HasPrefix(verifier, "SCRAM-SHA-256$10000:") {
		t.Fatalf("got %q, %v", verifier, err)
	}
	if _, err := ComputeVerifier("pencil", 4095); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want a refusal of fewer than 4096 iterations", err)
	}
}

func TestParseURI(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want URI
	}{
		{
			name: "full",
			raw:  "chunk://bot:secret@127.0.0.1:4242/world",
			want: URI{Scheme: "chunk", Host: "127.0.0.1", Port: 4242, User: "bot", Password: "secret", Path: "/world"},
		},
		{
			name: "secure",
			raw:  "chunks://bot:secret@chunkdb.local:5000/",
			want: URI{Scheme: "chunks", Secure: true, Host: "chunkdb.local", Port: 5000, User: "bot", Password: "secret", Path: "/"},
		},
		{
			name: "default port and path",
			raw:  "chunk://host",
			want: URI{Scheme: "chunk", Host: "host", Port: DefaultPort, Path: "/"},
		},
		{
			name: "percent-encoded password",
			raw:  "chunk://bot:p%40ss%3Aw%2Fd%25@host:1/",
			want: URI{Scheme: "chunk", Host: "host", Port: 1, User: "bot", Password: "p@ss:w/d%", Path: "/"},
		},
		{
			name: "user without password",
			raw:  "chunk://bot@host:1/",
			want: URI{Scheme: "chunk", Host: "host", Port: 1, User: "bot", Path: "/"},
		},
		{
			name: "ipv6 host",
			raw:  "chunk://bot:secret@[::1]:4242/",
			want: URI{Scheme: "chunk", Host: "::1", Port: 4242, User: "bot", Password: "secret", Path: "/"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := ParseURI(testCase.raw)
			if err != nil {
				t.Fatalf("ParseURI(%q): %v", testCase.raw, err)
			}
			if got != testCase.want {
				t.Fatalf("got %+v, want %+v", got, testCase.want)
			}
		})
	}
}

func TestParseURIRejectsBadInput(t *testing.T) {
	cases := map[string]string{
		"unsupported scheme": "http://host:4242/",
		"missing host":       "chunk:///",
		"port out of range":  "chunk://host:70000/",
		"non-numeric port":   "chunk://host:abc/",
		"password, no user":  "chunk://:secret@host:1/",
		"bad escape":         "chunk://bot:%zz@host:1/",
	}

	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseURI(raw); !errors.Is(err, ErrConnection) {
				t.Fatalf("got %v, want ErrConnection", err)
			}
		})
	}
}

func TestURIString(t *testing.T) {
	cases := []struct {
		name string
		uri  URI
		want string
	}{
		{
			name: "with user and password",
			uri:  URI{Scheme: "chunk", Host: "127.0.0.1", Port: 4242, User: "bot", Password: "p@ss:w/d", Path: "/"},
			want: "chunk://bot:p%40ss%3Aw%2Fd@127.0.0.1:4242/",
		},
		{
			name: "with user only",
			uri:  URI{Scheme: "chunk", Host: "127.0.0.1", Port: 4242, User: "bot", Path: "/"},
			want: "chunk://bot@127.0.0.1:4242/",
		},
		{
			name: "without user",
			uri:  URI{Scheme: "chunk", Host: "127.0.0.1", Port: 4242, Path: "/"},
			want: "chunk://127.0.0.1:4242/",
		},
		{
			name: "secure flag wins over scheme",
			uri:  URI{Scheme: "chunk", Secure: true, Host: "host", Port: 1, Path: "/"},
			want: "chunks://host:1/",
		},
		{
			name: "ipv6 host is bracketed",
			uri:  URI{Scheme: "chunk", Host: "::1", Port: 4242, Path: "/"},
			want: "chunk://[::1]:4242/",
		},
		{
			name: "empty path defaults",
			uri:  URI{Scheme: "chunk", Host: "host", Port: 4242},
			want: "chunk://host:4242/",
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := testCase.uri.String(); got != testCase.want {
				t.Fatalf("got %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestURIRoundTrip(t *testing.T) {
	const raw = "chunks://bot:p%40ss@example.test:9000/world"
	parsed, err := ParseURI(raw)
	if err != nil {
		t.Fatalf("ParseURI: %v", err)
	}
	if got := parsed.String(); got != raw {
		t.Fatalf("got %q, want %q", got, raw)
	}
}

func TestURIAddress(t *testing.T) {
	uri := URI{Host: "::1", Port: 4242}
	if got := uri.Address(); got != "[::1]:4242" {
		t.Fatalf("got %q, want %q", got, "[::1]:4242")
	}
}

func TestParseURIErrorsGiveNextStep(t *testing.T) {
	cases := map[string]string{
		"127.0.0.1:4242":          "add chunk://",
		"admin@127.0.0.1:4242":    "add chunk://",
		"http://host:4242/":       "use chunk:// for a plain listener or chunks:// for TLS",
		"chunk:///":               "for example chunk://user:password@host:4242/",
		"chunk://host:70000/":     "use a port from 1 to 65535",
		"chunk://:secret@host:1/": "use chunk://user:password@host:4242/",
		"chunk://bot:%zz@host:1/": "percent-encode reserved characters",
	}
	for raw, hint := range cases {
		_, err := ParseURI(raw)
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), hint) {
			t.Errorf("ParseURI(%q) = %v, want ErrConnection with %q", raw, err, hint)
		}
	}
}

// An error of a URI must not show any part of the password, whatever is wrong
// with the URI: a log can keep the error.
func TestURIErrorsHidePassword(t *testing.T) {
	forms := []string{
		"chunk://admin:%s@127.0.0.1:4242/world", "chunks://admin:%s@a.example,b.example:1/world", "chunk://admin:%s@/world",
		"chunk://admin:%s@127.0.0.1:88888/world", "chunk://admin:%s@127.0.0.1/a/b", "chunk://admin:%s@127.0.0.1/Bad-Table",
		"admin:%s@127.0.0.1:4242", "http://admin:%s@127.0.0.1", "chunk:/admin:%s@127.0.0.1", "%s://admin@127.0.0.1", "chunk://:%s@127.0.0.1",
		"chunk://%s@127.0.0.1", "chunk://admin%%3A%s@127.0.0.1", "chunk://admin:%s", "chunk://admin:%s/world", "chunk://127.0.0.1/%s", "%s",
	}
	refused := 0
	for c := rune(1); c < 128; c++ {
		for _, password := range []string{"Se3" + string(c) + "cR8", "4711" + string(c) + "cR8", "se3" + string(c) + "cr8", "99999" + string(c) + "cR8"} {
			for _, form := range forms {
				raw := fmt.Sprintf(form, password)
				_, err := NewClient(Options{URI: raw})
				if err == nil {
					continue
				}
				refused++
				for e := err; e != nil; e = errors.Unwrap(e) {
					text := fmt.Sprintf("%v %+v %#v", e, e, e)
					for _, part := range []string{"Se3", "cR8", "se3", "cr8", "4711", "99999"} {
						if strings.Contains(text, part) {
							t.Fatalf("the error of %q shows %q: %s", raw, part, text)
						}
					}
				}
			}
		}
	}
	if refused < 5000 {
		t.Fatalf("only %d URIs were refused", refused)
	}
	// A reserved character must not turn the password into a port and a path.
	for _, password := range []string{"12/x", "12?x", "12#x"} {
		if _, err := ParseURI("chunk://admin:" + password + "@host/world"); !errors.Is(err, ErrConnection) {
			t.Fatalf("password %q: %v", password, err)
		}
	}
}

func TestURITable(t *testing.T) {
	for path, want := range map[string]string{"/": "", "": "", "/terrain": "terrain"} {
		got, err := URI{Path: path}.Table()
		if err != nil || got != want {
			t.Fatalf("Table(%q) = %q, %v; want %q", path, got, err, want)
		}
	}
	if _, err := TableFromPath("/a/b"); !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want a connection error for a two-segment path", err)
	}
	if _, err := NewClient(Options{URI: "chunk://h:1/a/b"}); err == nil {
		t.Fatal("NewClient accepted a two-segment path")
	}
}
