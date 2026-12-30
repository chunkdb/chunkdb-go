package integration_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/doc"
	"go/format"
	"go/parser"
	"go/token"
	"io"
	"net"
	neturl "net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

var documentationExampleNames = map[string]bool{
	"ExampleClient_SetBlock":             true,
	"ExampleClient_SetBlock_condition":   true,
	"ExampleClient_SetBlock_requestID":   true,
	"ExampleClient_GetBlocksWhere":       true,
	"ExampleClient_GetChunk":             true,
	"ExampleClient_Transaction":          true,
	"ExampleClient_Watch":                true,
	"ExampleClient_SubscribeArea":        true,
	"ExampleClient_CreateSlot":           true,
	"ExampleConnect":                     true,
	"ExampleConnectPool":                 true,
	"ExampleConnect_readOwnWrites":       true,
	"ExampleClient_ShowReplicationGroup": true,
	"ExampleClient_CreateUser":           true,
	"ExampleParseBits":                   true,
	"ExampleClient_Migrate":              true,
	"ExampleClient_Do_backup":            true,
	"ExampleClient_FlushWAL":             true,
	"ExampleClient_GetAreaAroundPage":    true,
}

func TestDocumentationExamplesAreDiscoverable(t *testing.T) {
	path := filepath.Join(integration.ModuleRoot, "example_test.go")
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	discovered := make(map[string]bool)
	for _, example := range doc.Examples(file) {
		discovered["Example"+example.Name] = true
	}
	for name := range documentationExampleNames {
		if !discovered[name] {
			t.Errorf("%s is missing from the Go package examples", name)
		}
	}
}

// Examples without Output comments compile under go test. This test executes
// them in separate processes against real servers and checks the guide output.
func TestIntegrationDocumentationExamples(t *testing.T) {
	docs := checkoutDoc(t, "docs")
	integration.ServerBinary(t, integration.RepositoryRoot)
	source, err := os.ReadFile(filepath.Join(integration.ModuleRoot, "example_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	pages, err := filepath.Glob(filepath.Join(docs, "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	// Build the package test binary once for all checked examples.
	binary := filepath.Join(t.TempDir(), "documentation.test")
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	args := []string{"test", "-c", "-o", binary}
	if documentationRace {
		args = append(args, "-race")
	}
	build := exec.CommandContext(t.Context(), "go", append(args, ".")...)
	build.Dir = integration.ModuleRoot
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build documentation examples: %v\n%s", err, output)
	}
	pattern := regexp.MustCompile("(?s)<!-- go-example: ([A-Za-z_]+) -->\\n```go\\n(.*?)\\n```\\n\\n```output\\n(.*?)\\n```")
	seen := make(map[string]bool)
	for _, page := range pages {
		doc, err := os.ReadFile(page)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range pattern.FindAllStringSubmatch(string(doc), -1) {
			name, input, expected := match[1], match[2], match[3]+"\n"
			seen[name] = true
			t.Run(name, func(t *testing.T) {
				if !documentationExampleNames[name] {
					t.Fatalf("unknown example %s in %s", name, page)
				}
				start := strings.Index(string(source), "// docs:begin "+name+"\n")
				end := strings.Index(string(source), "// docs:end "+name+"\n")
				if start < 0 || end <= start {
					t.Fatalf("missing source markers for %s", name)
				}
				body := string(source)[start+len("// docs:begin "+name+"\n") : end]
				formatBody := func(code string) string {
					formatted, err := format.Source([]byte("package main\nfunc example() {\n" + strings.TrimSpace(code) + "\n}\n"))
					if err != nil {
						t.Fatalf("invalid %s input: %v", name, err)
					}
					return string(formatted)
				}
				if formatBody(input) != formatBody(body) {
					t.Fatalf("%s snippet differs from checked Example function", page)
				}
				server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Args: []string{"--backup-dir", t.TempDir()}})
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				client := testclient.Connect(t, server, nil)
				t.Logf("server: %s; protocol: %d", client.ServerInfo().ServerVersion, client.ServerInfo().Protocol)
				if name == "ExampleClient_SetBlock_requestID" && !client.ServerInfo().Supports("request_ids") {
					t.Skip("the server has no request IDs")
				}
				if name == "ExampleConnect_readOwnWrites" && !client.ServerInfo().Supports("read_positions") {
					t.Skip("the server has no read positions")
				}
				if name == "ExampleClient_GetAreaAroundPage" && !client.ServerInfo().Supports("area_within") {
					t.Skip("the server does not report area_within")
				}
				if err := client.CreateTable(ctx, "world_go", chunkdb.TableSpec{
					Columns:    []chunkdb.ColumnDef{{Name: "tile", Type: chunkdb.TypeUint(8)}, {Name: "label", Type: chunkdb.TypeText(16)}},
					ChunkWidth: 2, ChunkHeight: 2,
				}); err != nil {
					t.Fatal(err)
				}
				for _, x := range []int64{0, 2} {
					if _, err := client.SetBlock(ctx, "world_go", x, 0, chunkdb.Record{"tile": 1, "label": "grass"}); err != nil {
						t.Fatal(err)
					}
				}
				if name == "ExampleClient_GetBlocksWhere" {
					enableLookupTestIndexes(t, client)
					if err := client.CreateIndex(ctx, "world_go", "by_label", "tile"); err != nil {
						t.Fatal(err)
					}
				}
				// Release the setup connection before the example opens its own
				// connections; each ordinary connection occupies one worker.
				if err := client.Close(); err != nil {
					t.Fatal(err)
				}
				command := exec.CommandContext(ctx, binary, "-test.run=^TestDocumentationExampleProcess$", "-test.timeout=10s")
				command.Dir = integration.ModuleRoot
				command.Env = append(os.Environ(), "CHUNKDB_URI="+server.URI, "CHUNKDB_DOCUMENTATION_EXAMPLE="+name)
				output, err := command.CombinedOutput()
				if err != nil {
					t.Fatalf("%s failed: %v\n%s", name, err, output)
				}
				actual := strings.TrimSuffix(string(output), "PASS\n")
				if actual != expected {
					t.Fatalf("%s output = %q, want %q", page, actual, expected)
				}
				if name == "ExampleClient_GetBlocksWhere" {
					client := testclient.Connect(t, server, nil)
					block, err := client.GetBlock(ctx, "world_go", 0, 0)
					if err != nil || block["tile"] != uint64(1) || block["label"] != "grass" {
						t.Fatalf("lookup example modified world_go: %v, %v", block, err)
					}
				}
				t.Logf("%s:\n%s", page, actual)
			})
		}
	}
	for name := range documentationExampleNames {
		if !seen[name] {
			t.Errorf("%s has no checked guide block", name)
		}
	}
}

// holdingProxy forwards connections to a server until hold is called.
// After that it discards bytes from clients, so acknowledgements never reach the server.
type holdingProxy struct {
	listener net.Listener
	target   string
	holding  atomic.Bool
	mu       sync.Mutex
	conns    []net.Conn
}

func startHoldingProxy(t *testing.T, target string) *holdingProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &holdingProxy{listener: listener, target: target}
	t.Cleanup(p.close)
	go p.serve()
	return p
}

func (p *holdingProxy) serve() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.target)
		if err != nil {
			client.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, client, server)
		p.mu.Unlock()
		go func() {
			_, _ = io.Copy(client, server)
			client.Close()
		}()
		go func() {
			buffer := make([]byte, 32*1024)
			for {
				n, err := client.Read(buffer)
				if n > 0 && !p.holding.Load() {
					if _, err := server.Write(buffer[:n]); err != nil {
						break
					}
				}
				if err != nil {
					break
				}
			}
			server.Close()
		}()
	}
}

func (p *holdingProxy) hold() { p.holding.Store(true) }

func (p *holdingProxy) close() {
	p.listener.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.Close()
	}
}

// collector runs the journal example and records its output.
type collector struct {
	command *exec.Cmd
	lines   chan string
	exited  chan struct{}
	err     error
	mu      sync.Mutex
	output  strings.Builder
}

func startCollector(t *testing.T, binary, uri, journal string, args ...string) *collector {
	t.Helper()
	command := exec.Command(binary, append([]string{"-table", "journal_go", "-file", journal}, args...)...)
	command.Env = append(os.Environ(), "CHUNKDB_URI="+uri)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	// The example prints a few lines per change; the buffer holds every line of this test.
	c := &collector{command: command, lines: make(chan string, 1024), exited: make(chan struct{})}
	command.Stderr = &lockedWriter{c: c}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			c.record(scanner.Text() + "\n")
			c.lines <- scanner.Text()
		}
		close(c.lines)
		c.err = command.Wait()
		close(c.exited)
	}()
	t.Cleanup(func() {
		_ = command.Process.Kill()
		<-c.exited
	})
	return c
}

type lockedWriter struct{ c *collector }

func (w *lockedWriter) Write(b []byte) (int, error) {
	w.c.record(string(b))
	return len(b), nil
}

func (c *collector) record(text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.output.WriteString(text)
}

func (c *collector) text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.output.String()
}

// waitLine returns the next output line, which must start with prefix.
func (c *collector) waitLine(t *testing.T, prefix string) string {
	t.Helper()
	select {
	case line, ok := <-c.lines:
		if !ok || !strings.HasPrefix(line, prefix) {
			t.Fatalf("collector line %q, want prefix %q; output:\n%s", line, prefix, c.text())
		}
		return line
	case <-time.After(30 * time.Second):
		t.Fatalf("no collector line %q; output:\n%s", prefix, c.text())
	}
	return ""
}

// waitStored waits for the stored line of a change; only skipped duplicates and schema lines may come first.
func (c *collector) waitStored(t *testing.T, epoch string, revision uint64) {
	t.Helper()
	want := fmt.Sprintf("stored %s:%d", epoch, revision)
	for {
		if line := c.waitLine(t, ""); line == want {
			return
		} else if !strings.HasPrefix(line, "skipped ") && !strings.HasPrefix(line, "stored schema ") {
			t.Fatalf("collector line %q, want %q; output:\n%s", line, want, c.text())
		}
	}
}

func (c *collector) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-c.exited:
		return c.err
	case <-time.After(30 * time.Second):
		t.Fatalf("collector did not exit; output:\n%s", c.text())
	}
	return nil
}

// journalLines returns the journal as "schema <version>" and "change <revision> schema <version>" lines.
func journalLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, line := range strings.SplitAfter(string(data), "\n") {
		if line == "" {
			continue
		}
		var stored struct {
			Kind          string            `json:"kind"`
			Revision      uint64            `json:"revision"`
			SchemaVersion uint64            `json:"schema_version"`
			Columns       []json.RawMessage `json:"columns"`
			Blocks        []struct {
				After map[string]any `json:"after"`
			} `json:"blocks"`
		}
		if !strings.HasSuffix(line, "\n") || json.Unmarshal([]byte(line), &stored) != nil {
			t.Fatalf("journal line %q", line)
		}
		switch {
		case stored.Kind == "schema" && len(stored.Columns) > 0:
			lines = append(lines, fmt.Sprintf("schema %d", stored.SchemaVersion))
		case stored.Kind == "change" && len(stored.Blocks) == 1:
			lines = append(lines, fmt.Sprintf("change %d schema %d", stored.Revision, stored.SchemaVersion))
		default:
			t.Fatalf("journal line %q", line)
		}
	}
	return lines
}

func TestIntegrationJournalExampleResumesWithoutDuplicates(t *testing.T) {
	s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 6})
	binary := filepath.Join(t.TempDir(), "journal")
	build := exec.CommandContext(t.Context(), "go", "build", "-race", "-o", binary, "./examples/journal")
	build.Dir = integration.ModuleRoot
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build journal example: %v\n%s", err, output)
	}
	c := testclient.Connect(t, s, nil)
	createTable(t, c, "journal_go", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "tile", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	// A change before the slot exists is not in the journal.
	if _, err := c.SetBlock(t.Context(), "journal_go", 0, 0, chunkdb.Record{"tile": 1}); err != nil {
		t.Fatal(err)
	}
	schema, err := c.Describe(t.Context(), "journal_go")
	if err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(t.TempDir(), "journal.jsonl")
	proxy := startHoldingProxy(t, s.Address())
	parsed, err := chunkdb.ParseURI(s.URI)
	if err != nil {
		t.Fatal(err)
	}
	host, port, _ := net.SplitHostPort(proxy.listener.Addr().String())
	parsed.Host = host
	if parsed.Port, err = strconv.Atoi(port); err != nil {
		t.Fatal(err)
	}

	first := startCollector(t, binary, parsed.String(), journal)
	first.waitLine(t, "watching journal_go slot journal from ")
	// From here no acknowledgement reaches the server, as if each one were lost to a crash after the store synced.
	proxy.hold()
	var stored []uint64
	want := []string{"schema 1"}
	for x := int64(1); x <= 3; x++ {
		revision, err := c.SetBlock(t.Context(), "journal_go", x, 0, chunkdb.Record{"tile": x},
			chunkdb.WithTag(nil), chunkdb.WithPublish("orders", []byte{0, 255, byte(x)}))
		if err != nil {
			t.Fatal(err)
		}
		first.waitStored(t, schema.Epoch, revision)
		stored = append(stored, revision)
		want = append(want, fmt.Sprintf("change %d schema 1", revision))
	}
	// The first collector stored and synced each change, but none of its acknowledgements arrived.
	if err := first.command.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = first.wait(t)
	slots, err := c.Slots(t.Context(), "journal_go")
	if err != nil || len(slots) != 1 || slots[0].Acked >= stored[0] {
		t.Fatalf("slot before resume = %+v, %v; want acked below %d", slots, err, stored[0])
	}
	// A crash during a write leaves a last line without its newline, which the resumed run removes.
	torn, err := os.OpenFile(journal, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := torn.WriteString(`{"kind":"change","epoch":"`); err != nil {
		t.Fatal(err)
	}
	if err := torn.Close(); err != nil {
		t.Fatal(err)
	}

	// The server can still hold the killed collector's watch, so the resumed run takes it over.
	second := startCollector(t, binary, s.URI, journal, "-takeover")
	second.waitLine(t, "watching journal_go slot journal from ")
	revision, err := c.SetBlock(t.Context(), "journal_go", 0, 1, chunkdb.Record{"tile": 4})
	if err != nil {
		t.Fatal(err)
	}
	second.waitStored(t, schema.Epoch, revision)
	stored = append(stored, revision)
	want = append(want, fmt.Sprintf("change %d schema 1", revision))
	// A schema change is stored once, before the first change that uses its columns.
	if err := c.AddColumn(t.Context(), "journal_go", chunkdb.ColumnDef{Name: "light", Type: chunkdb.TypeUint(4), Default: 15}); err != nil {
		t.Fatal(err)
	}
	if revision, err = c.SetBlock(t.Context(), "journal_go", 1, 1, chunkdb.Record{"tile": 5}); err != nil {
		t.Fatal(err)
	}
	second.waitStored(t, schema.Epoch, revision)
	stored = append(stored, revision)
	want = append(want, "schema 2", fmt.Sprintf("change %d schema 2", revision))
	if err := second.command.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := second.wait(t); err != nil || !strings.HasSuffix(second.text(), "stopped\n") {
		t.Fatalf("second collector: %v\n%s", err, second.text())
	}
	if got := journalLines(t, journal); !reflect.DeepEqual(got, want) {
		t.Fatalf("journal = %q, want each change and schema version once: %q", got, want)
	}
	data, err := os.ReadFile(journal)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(data), "\n")
	for i, line := range lines[1:4] {
		var entry struct {
			Tag      []byte
			Messages []chunkdb.Message
		}
		wantMessages := []chunkdb.Message{{Channel: "orders", Payload: []byte{0, 255, byte(i + 1)}}}
		if err := json.Unmarshal([]byte(line), &entry); err != nil || entry.Tag == nil || len(entry.Tag) != 0 || !reflect.DeepEqual(entry.Messages, wantMessages) {
			t.Fatalf("metadata after restart: %s, %v", line, err)
		}
	}
	slots, err = c.Slots(t.Context(), "journal_go")
	if err != nil || len(slots) != 1 || slots[0].Acked != revision {
		t.Fatalf("slot after resume = %+v, %v; want acked %d", slots, err, revision)
	}
}

// worldReadmeCommand is the README's run command; the test runs the local
// example in its place, so a change is checked before it is published.
const worldReadmeCommand = "go run github.com/chunkdb/chunkdb-go/v2/examples/world@latest"

// checkoutDoc finds fixtures that live outside the published module archive.
func checkoutDoc(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join(integration.RepositoryRoot, name)
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) && os.Getenv("CHUNKDB_GO_REQUIRE_CHECKOUT_DOCS") != "1" {
			t.Skipf("repository fixture %s is outside the module", name)
		}
		t.Fatal(err)
	}
	return path
}

// readmeBlock returns the body of the first fenced block of the given kind
// in the README's world section.
func readmeBlock(t *testing.T, kind string) string {
	t.Helper()
	readme, err := os.ReadFile(checkoutDoc(t, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, section, found := strings.Cut(string(readme), "## Store and watch blocks\n")
	if !found {
		t.Fatal("README has no world section")
	}
	_, after, found := strings.Cut(section, "```"+kind+"\n")
	if !found {
		t.Fatalf("README has no %s block", kind)
	}
	body, _, found := strings.Cut(after, "```")
	if !found {
		t.Fatalf("README %s block has no closing fence", kind)
	}
	return body
}

// TestWorldReadmeSnippet checks that the README's Migrate snippet is the
// code the world example runs.
func TestWorldReadmeSnippet(t *testing.T) {
	snippet := readmeBlock(t, "go")
	source, err := os.ReadFile(filepath.Join(integration.ModuleRoot, "examples", "world", "main.go"))
	if err != nil {
		t.Fatal(err)
	}
	squash := func(text string) string { return strings.Join(strings.Fields(text), " ") }
	if !strings.Contains(snippet, "client.Migrate(") || !strings.Contains(squash(string(source)), squash(snippet)) {
		t.Fatalf("README Go snippet is not in v2/examples/world/main.go:\n%s", snippet)
	}
}

func TestIntegrationPlayerExample(t *testing.T) {
	s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	const want = `player at 24 0 sees 3 chunks
chunk 2 0 changed: tile 9
chunk 0 0 left
chunk 3 0 loaded
player at 40 0 sees 3 chunks
`
	for range 2 {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		command := exec.CommandContext(ctx, "go", "run", "-race", "./examples/player")
		command.Dir = integration.ModuleRoot
		command.Env = append(os.Environ(), "CHUNKDB_URI="+s.URI)
		output, err := command.CombinedOutput()
		cancel()
		if err != nil || string(output) != want {
			t.Fatalf("player example: %v\n%s", err, output)
		}
	}
}

func TestIntegrationWorldExample(t *testing.T) {
	commands := readmeBlock(t, "bash")
	expected := readmeBlock(t, "output")
	if !strings.Contains(commands, "\n"+worldReadmeCommand+"\n") || !strings.Contains(commands, "127.0.0.1:4242") {
		t.Fatalf("README world commands changed:\n%s", commands)
	}
	s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	script := strings.Replace(commands, worldReadmeCommand, "go run -race ./examples/world", 1)
	script = strings.ReplaceAll(script, "127.0.0.1:4242", s.Host+":"+strconv.Itoa(s.Port))
	for _, status := range []string{"applied", "skipped"} {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		command := exec.CommandContext(ctx, "sh", "-e", "-c", script)
		command.Dir = integration.ModuleRoot
		// The Quick start password is URI-safe; the test password needs escaping.
		command.Env = append(os.Environ(), "CHUNKDB_PASSWORD="+neturl.QueryEscape(integration.AdminPassword))
		output, err := command.CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("world example: %v\n%s", err, output)
		}
		t.Logf("world example (%s):\n%s", status, output)
		want := strings.Replace(expected, "schema: applied", "schema: "+status, 1)
		if string(output) != want {
			t.Fatalf("world example output = %q, want README output %q", output, want)
		}
	}
	c := testclient.Connect(t, s, nil)
	area, err := c.GetArea(t.Context(), "world_go", 0, 0, 1, 1)
	if err != nil || len(area) != 4 {
		t.Fatal(area, err)
	}
	for y := int64(0); y < 4; y++ {
		for x := int64(0); x < 4; x++ {
			want := chunkdb.Record{"tile": uint64(1), "label": "grass"}
			if x == 0 && y == 0 {
				want = chunkdb.Record{"tile": uint64(2), "label": "water"}
			}
			got, err := c.GetBlock(t.Context(), "world_go", x, y)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatal(x, y, got, err)
			}
		}
	}
}
