package scram_test

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/scram"
)

// boundServerFinal plays the server side of a login bound with binding: it
// checks the client-final message and returns the server signature.
func boundServerFinal(t *testing.T, login scram.Login, binding scram.Binding, final string) string {
	t.Helper()
	fake := &fakeserver.Login{User: boundUser, Password: boundPassword}
	serverFirst := "r=" + boundClientNonce + fakeserver.Nonce + ",s=" + base64.StdEncoding.EncodeToString([]byte("fake-salt-16byte")) + ",i=4096"
	attribute := "c=" + base64.StdEncoding.EncodeToString(append([]byte(binding.Header()), binding.Data...))
	signature, ok := fake.Check(strings.TrimPrefix(login.ClientFirst(), binding.Header()), serverFirst, attribute, final)
	if !ok {
		t.Fatalf("the server refused client-final %q with %s", final, attribute)
	}
	return signature
}

func TestScramChannelBinding(t *testing.T) {
	serverFirst := "r=" + boundClientNonce + fakeserver.Nonce + ",s=" + base64.StdEncoding.EncodeToString([]byte("fake-salt-16byte")) + ",i=4096"
	data := bytes.Repeat([]byte{0xa5}, 32)
	cases := []struct {
		binding scram.Binding
		first   string
		c       string
	}{
		{scram.Binding{}, "n,,", "c=biws"},
		{scram.Binding{Kind: "tls-exporter", Data: data}, "p=tls-exporter,,",
			"c=" + base64.StdEncoding.EncodeToString(append([]byte("p=tls-exporter,,"), data...))},
		{scram.Binding{Kind: "tls-server-end-point", Data: data}, "p=tls-server-end-point,,",
			"c=" + base64.StdEncoding.EncodeToString(append([]byte("p=tls-server-end-point,,"), data...))},
	}
	finals := make(map[string]bool)
	signatures := make(map[string]bool)
	for _, testCase := range cases {
		login := scram.NewLogin(boundUser, boundClientNonce, testCase.binding)
		if got, want := login.ClientFirst(), testCase.first+"n=user,r="+boundClientNonce; got != want {
			t.Fatalf("got client-first %q, want %q", got, want)
		}
		answer, err := login.ClientFinal(boundPassword, serverFirst)
		final, signature := answer.Message, answer.ServerSignature
		if err != nil {
			t.Fatalf("clientFinal: %v", err)
		}
		if !strings.HasPrefix(final, testCase.c+",r="+boundClientNonce+fakeserver.Nonce+",p=") {
			t.Fatalf("got client-final %q, want it to start with %s", final, testCase.c)
		}
		// The proof and the server signature cover the c= attribute.
		if want := boundServerFinal(t, login, testCase.binding, final); signature != want {
			t.Fatalf("got server signature %q, want %q", signature, want)
		}
		finals[final], signatures[signature] = true, true
	}
	if len(finals) != len(cases) || len(signatures) != len(cases) {
		t.Fatalf("got %d proofs and %d signatures for %d bindings", len(finals), len(signatures), len(cases))
	}

	// Other binding data gives another proof.
	login := scram.NewLogin(boundUser, boundClientNonce, scram.Binding{Kind: "tls-exporter", Data: data})
	answer, _ := login.ClientFinal(boundPassword, serverFirst)
	final := answer.Message
	other := scram.Binding{Kind: "tls-exporter", Data: bytes.Repeat([]byte{0x5a}, 32)}
	attribute := "c=" + base64.StdEncoding.EncodeToString(append([]byte(other.Header()), other.Data...))
	if _, ok := (&fakeserver.Login{User: boundUser, Password: boundPassword}).Check(strings.TrimPrefix(login.ClientFirst(), "p=tls-exporter,,"), serverFirst, attribute, final); ok {
		t.Fatal("a login bound to other data was accepted")
	}
}

const (
	boundUser        = "user"
	boundPassword    = "pencil"
	boundClientNonce = "rOprNGfwEbeRWgbNEkqO"
)
