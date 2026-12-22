package integration

import (
	"strings"
	"testing"
)

func TestServerOutputConcurrentSnapshots(t *testing.T) {
	const line = "server diagnostic\n"
	const lines = 100
	want := strings.Repeat(line, lines)
	var output serverOutput
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range lines {
			_, _ = output.Write([]byte(line))
		}
	}()
	t.Cleanup(func() { <-done })
	for range lines {
		if snapshot := output.String(); !strings.HasPrefix(want, snapshot) || len(snapshot)%len(line) != 0 {
			t.Fatalf("incomplete diagnostic: %q", snapshot)
		}
	}
	<-done
	if got := output.String(); got != want {
		t.Fatalf("captured %d bytes, want %d", len(got), len(want))
	}
}

func TestServerReadiness(t *testing.T) {
	const line = "2026-12-13 INFO server pid=42 ready to accept connections protocol=tls host=127.0.0.1 port=54321 tls=on workers=2"
	ready := make(chan string, 1)
	output := serverOutput{ready: ready}
	for _, part := range []string{"message\n" + line[:34], line[34:]} {
		_, _ = output.Write([]byte(part))
		if len(ready) != 0 {
			t.Fatal("accepted incomplete readiness line")
		}
	}
	_, _ = output.Write([]byte("\r\ntrailing diagnostic\n"))
	select {
	case got := <-ready:
		if port, err := readyPort(got, 42, true); err != nil || port != 54321 {
			t.Fatal(port, err)
		}
	default:
		t.Fatal("missing readiness notification")
	}
	for _, bad := range []string{"0", "65536", "-1", "abc"} {
		if _, err := readyPort(strings.Replace(line, "54321", bad, 1), 42, true); err == nil {
			t.Fatal("accepted port", bad)
		}
	}
	if _, err := readyPort(line, 43, true); err == nil {
		t.Fatal("accepted a different process")
	}
	if _, err := readyPort(line, 42, false); err == nil {
		t.Fatal("accepted a different transport")
	}
}
