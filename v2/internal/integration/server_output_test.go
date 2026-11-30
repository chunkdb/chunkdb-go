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
