// Package integration starts the real server for integration tests.
package integration

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	neturl "net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/scram"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// ModuleRoot and RepositoryRoot are relative to the integration test directory.
const (
	ModuleRoot     = "../.."
	RepositoryRoot = "../../.."
)

// These tests run against a real chunkdb server binary. They are skipped when
// no binary is available, so `go test ./...` still works in a bare checkout.
//
// The binary is looked up as:
//  1. $CHUNKDB_SERVER_BIN
//  2. $CHUNKDB_REPO_ROOT/build-js-tests/chunkdb_server
//  3. ../chunkdb/build-js-tests/chunkdb_server
//
// Build one with, from the chunkdb repository:
//
//	cmake -S . -B build-js-tests -DCHUNKDB_WITH_TLS=ON && cmake --build build-js-tests --target chunkdb_server

// The administrator every test server starts with, unless it runs with
// --auth none. The password needs %XX escapes in a URI.
const (
	Admin         = "admin"
	AdminPassword = "admin:p@ss/word"
)

func ServerBinary(t *testing.T, repoRoot string) string {
	t.Helper()

	repoRoot, err := filepath.Abs(repoRoot)
	if err != nil {
		t.Fatal(err)
	}

	if fromEnv := os.Getenv("CHUNKDB_SERVER_BIN"); fromEnv != "" {
		if !filepath.IsAbs(fromEnv) && filepath.Base(fromEnv) != fromEnv {
			return filepath.Join(repoRoot, fromEnv)
		}
		return fromEnv
	}

	name := "chunkdb_server"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}

	root := os.Getenv("CHUNKDB_REPO_ROOT")
	if root == "" {
		root = filepath.Join(repoRoot, "..", "chunkdb")
	} else if !filepath.IsAbs(root) {
		root = filepath.Join(repoRoot, root)
	}

	candidate := filepath.Join(root, "build-js-tests", name)
	if _, err := os.Stat(candidate); err != nil {
		t.Skipf("chunkdb server binary not found at %s; set CHUNKDB_SERVER_BIN to run integration tests", candidate)
	}
	return candidate
}

type Server struct {
	// URI logs in as the administrator. Base has no login.
	URI   string
	Base  string
	Host  string
	Port  int
	CAPEM []byte
	stop  func()
}

// Stop ends the server before the end of the test.
func (s *Server) Stop() { s.stop() }

// Accepts reports whether the server binary knows a flag.
func Accepts(t *testing.T, repoRoot, flag string) bool {
	t.Helper()
	help, err := exec.CommandContext(t.Context(), ServerBinary(t, repoRoot), "--help").CombinedOutput()
	if err != nil {
		t.Fatalf("server --help: %v\n%s", err, help)
	}
	return strings.Contains(string(help), flag)
}

// FreePort returns a port for a server that has to keep it over a restart.
func FreePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

// URIAs returns the server URI for the given credentials.
func (s *Server) URIAs(user, password string) string {
	parsed, _ := neturl.Parse(s.Base)
	switch {
	case password != "":
		parsed.User = neturl.UserPassword(user, password)
	case user != "":
		parsed.User = neturl.User(user)
	}
	return parsed.String()
}

type ServerConfig struct {
	TLS bool
	// TLSDir keeps the certificate for a later start. Empty makes a new one.
	TLSDir string
	// Port selects the port. Zero takes a free one.
	Port int
	// DataDir selects an existing directory, for example a read-only backup.
	DataDir string
	// AuthNone starts the server without users (--auth none).
	AuthNone bool
	// Workers sizes the server's worker pool. A worker runs one statement at a
	// time; idle connections do not occupy one.
	Workers int
	// Args are further server flags.
	Args []string
}

func StartServer(t *testing.T, repoRoot string, config ServerConfig) *Server {
	t.Helper()

	binary := ServerBinary(t, repoRoot)
	scheme := "chunk"
	if config.TLS {
		scheme = "chunks"
	}
	base := scheme + "://127.0.0.1:"

	workers := config.Workers
	if workers == 0 {
		workers = 2
	}

	dataDir := config.DataDir
	if dataDir == "" {
		dataDir = t.TempDir()
	}
	args := []string{
		"--listen-uri", base + strconv.Itoa(config.Port) + "/",
		"--data-dir", dataDir,
		"--durability", "relaxed",
		"--workers", strconv.Itoa(workers),
		"--log-level", "info",
	}

	server := &Server{Host: "127.0.0.1"}
	if config.AuthNone {
		args = append(args, "--auth", "none")
	} else {
		passwordFile := filepath.Join(t.TempDir(), "admin.password")
		if err := os.WriteFile(passwordFile, []byte(AdminPassword+"\n"), 0o600); err != nil {
			t.Fatalf("write admin password: %v", err)
		}
		args = append(args, "--admin-user", Admin, "--admin-password-file", passwordFile)
	}
	args = append(args, config.Args...)
	if config.TLS {
		certPath, keyPath, caPEM := writeTLSFixture(t, config.TLSDir)
		args = append(args, "--tls-cert", certPath, "--tls-key", keyPath)
		server.CAPEM = caPEM
	}

	command := exec.Command(binary, args...)
	ready := make(chan string, 1)
	output := serverOutput{ready: ready}
	command.Stdout = &output
	command.Stderr = &output
	if err := command.Start(); err != nil {
		t.Fatalf("start %s: %v", binary, err)
	}

	done := make(chan struct{})
	go func() {
		_ = command.Wait()
		close(done)
	}()
	server.stop = sync.OnceFunc(func() {
		_ = command.Process.Signal(os.Interrupt)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = command.Process.Kill()
			<-done
		}
	})
	t.Cleanup(server.stop)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	select {
	case <-ctx.Done():
		t.Fatalf("waiting for server readiness: %v\n%s", ctx.Err(), output.String())
	case <-done:
		t.Fatalf("server exited before readiness: %s\n%s", command.ProcessState, output.String())
	case line := <-ready:
		port, err := readyPort(line, command.Process.Pid, config.TLS)
		if err != nil {
			t.Fatalf("%v\n%s", err, output.String())
		}
		server.Port = port
	}
	server.Base = base + strconv.Itoa(server.Port) + "/"
	server.URI = server.Base
	if !config.AuthNone {
		server.URI = server.URIAs(Admin, AdminPassword)
	}
	if err := server.verifyHello(ctx, config.AuthNone); err != nil {
		t.Fatalf("server HELLO on %s: %v\n%s", server.Address(), err, output.String())
	}
	select {
	case <-done:
		t.Fatalf("server exited during startup: %s\n%s", command.ProcessState, output.String())
	default:
	}
	return server
}

func (s *Server) Address() string { return net.JoinHostPort(s.Host, strconv.Itoa(s.Port)) }

type serverOutput struct {
	mu     sync.Mutex
	text   strings.Builder
	ready  chan string
	offset int
}

func (o *serverOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	n, err := o.text.Write(p)
	for o.ready != nil {
		line, _, complete := strings.Cut(o.text.String()[o.offset:], "\n")
		if !complete {
			break
		}
		o.offset += len(line) + 1
		if strings.Contains(line, " ready to accept connections ") {
			o.ready <- line
			o.ready = nil
		}
	}
	return n, err
}

func (o *serverOutput) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.String()
}

func readyPort(line string, pid int, secure bool) (int, error) {
	protocol := "tcp"
	if secure {
		protocol = "tls"
	}
	_, fields, ok := strings.Cut(line, fmt.Sprintf(" INFO server pid=%d ready to accept connections ", pid))
	values := make(map[string]string)
	for _, field := range strings.Fields(fields) {
		key, value, _ := strings.Cut(field, "=")
		values[key] = value
	}
	port, err := strconv.ParseUint(values["port"], 10, 16)
	if !ok || err != nil || port == 0 || values["protocol"] != protocol || values["host"] != "127.0.0.1" {
		return 0, fmt.Errorf("unexpected server readiness line: %s", line)
	}
	return int(port), nil
}

// The harness is also used by tests inside the client package, so use the
// wire and SCRAM packages directly to check the listener's protocol.
func (s *Server) verifyHello(ctx context.Context, authNone bool) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", s.Address())
	if err != nil {
		return err
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return err
	}
	if s.CAPEM != nil {
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM(s.CAPEM)
		secure := tls.Client(conn, &tls.Config{ServerName: s.Host, RootCAs: roots})
		if err := secure.HandshakeContext(ctx); err != nil {
			return err
		}
		conn = secure
	}
	reader := bufio.NewReader(conn)
	call := func(statement string, params ...[]byte) (wire.Reply, error) {
		frame, err := wire.EncodeRequest("HELLO", statement, params)
		if err != nil {
			return wire.Reply{}, err
		}
		if _, err := conn.Write(frame); err != nil {
			return wire.Reply{}, err
		}
		return wire.ReadReply(reader)
	}
	var hello wire.Reply
	if authNone {
		hello, err = call("HELLO 3")
	} else {
		binding, err := scram.ChannelBinding("auto", conn)
		if err != nil {
			return err
		}
		nonce, err := scram.NewNonce()
		if err != nil {
			return err
		}
		login := scram.NewLogin(Admin, nonce, binding)
		first, err := call("HELLO 3 USER "+Admin+" $1", []byte(login.ClientFirst()))
		if err != nil {
			return err
		}
		challenge, ok := strings.CutPrefix(first.Text, "SCRAM ")
		if !ok || first.Kind != wire.ReplySimple {
			return fmt.Errorf("expected SCRAM challenge, got %s %s", first.Code, first.Message)
		}
		answer, err := login.ClientFinal(AdminPassword, challenge)
		if err != nil {
			return err
		}
		hello, err = call("AUTH $1", []byte(answer.Message))
		if err != nil {
			return err
		}
		signature, _ := hello.Lookup("server_signature")
		if string(signature.Bulk) != answer.ServerSignature {
			return fmt.Errorf("server signature mismatch")
		}
	}
	if err != nil {
		return err
	}
	protocol, _ := hello.Lookup("protocol")
	if version, ok := protocol.Uint64(); !ok || version != 3 {
		return fmt.Errorf("expected protocol 3, got %v", protocol)
	}
	return nil
}

// writeTLSFixture generates a self-signed certificate for 127.0.0.1 and returns
// the certificate path, key path, and the PEM bytes to trust it. It uses a
// certificate that dir has already.
func writeTLSFixture(t *testing.T, dir string) (certPath, keyPath string, caPEM []byte) {
	t.Helper()

	if dir == "" {
		dir = t.TempDir()
	}
	certPath, keyPath = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if known, err := os.ReadFile(certPath); err == nil {
		return certPath, keyPath, known
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}

	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "chunkdb-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
	}

	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}

	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	if err := os.WriteFile(certPath, caPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath, caPEM
}
