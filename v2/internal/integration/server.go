// Package integration starts the real server for integration tests.
package integration

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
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
	port := freePort(t)

	scheme := "chunk"
	if config.TLS {
		scheme = "chunks"
	}
	base := scheme + "://127.0.0.1:" + strconv.Itoa(port) + "/"

	workers := config.Workers
	if workers == 0 {
		workers = 2
	}

	dataDir := config.DataDir
	if dataDir == "" {
		dataDir = t.TempDir()
	}
	args := []string{
		"--listen-uri", base,
		"--data-dir", dataDir,
		"--durability", "relaxed",
		"--workers", strconv.Itoa(workers),
		"--log-level", "warn",
	}

	server := &Server{URI: base, Base: base, Host: "127.0.0.1", Port: port}
	if config.AuthNone {
		args = append(args, "--auth", "none")
	} else {
		passwordFile := filepath.Join(t.TempDir(), "admin.password")
		if err := os.WriteFile(passwordFile, []byte(AdminPassword+"\n"), 0o600); err != nil {
			t.Fatalf("write admin password: %v", err)
		}
		args = append(args, "--admin-user", Admin, "--admin-password-file", passwordFile)
		server.URI = server.URIAs(Admin, AdminPassword)
	}
	args = append(args, config.Args...)
	if config.TLS {
		certPath, keyPath, caPEM := writeTLSFixture(t)
		args = append(args, "--tls-cert", certPath, "--tls-key", keyPath)
		server.CAPEM = caPEM
	}

	command := exec.Command(binary, args...)
	var output serverOutput
	command.Stdout = &output
	command.Stderr = &output
	if err := command.Start(); err != nil {
		t.Fatalf("start %s: %v", binary, err)
	}

	t.Cleanup(func() {
		_ = command.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() {
			_ = command.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = command.Process.Kill()
			<-done
		}
	})

	waitForListener(t, server.Address(), &output)
	return server
}

func (s *Server) Address() string { return net.JoinHostPort(s.Host, strconv.Itoa(s.Port)) }

func freePort(t *testing.T) int {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().(*net.TCPAddr).Port
}

type serverOutput struct {
	mu   sync.Mutex
	text strings.Builder
}

func (o *serverOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.Write(p)
}

func (o *serverOutput) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.String()
}

func waitForListener(t *testing.T, address string, output *serverOutput) {
	t.Helper()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", address, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("server did not start on %s; output:\n%s", address, output.String())
}

// writeTLSFixture generates a self-signed certificate for 127.0.0.1 and returns
// the certificate path, key path, and the PEM bytes to trust it.
func writeTLSFixture(t *testing.T) (certPath, keyPath string, caPEM []byte) {
	t.Helper()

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

	dir := t.TempDir()
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, caPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath, caPEM
}
