package chunkdb

import (
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
)

func TestChannelBindingOptions(t *testing.T) {
	cases := []struct {
		opts Options
		want ChannelBinding
		err  string
	}{
		{Options{URI: "chunks://bot:pw@127.0.0.1/"}, ChannelBindingAuto, ""},
		{Options{URI: "chunk://127.0.0.1/", ChannelBinding: ChannelBindingAuto}, ChannelBindingAuto, ""},
		{Options{URI: "chunks://bot:pw@127.0.0.1/", ChannelBinding: ChannelBindingOff}, ChannelBindingOff, ""},
		{Options{URI: "chunks://bot:pw@127.0.0.1/", ChannelBinding: ChannelBindingRequire}, ChannelBindingRequire, ""},
		{Options{URI: "chunk://bot:pw@127.0.0.1/", TLS: true, ChannelBinding: ChannelBindingRequire}, ChannelBindingRequire, ""},
		{Options{URI: "chunk://bot:pw@127.0.0.1/", ChannelBinding: ChannelBindingRequire}, "", "needs TLS"},
		{Options{URI: "chunks://127.0.0.1/", ChannelBinding: ChannelBindingRequire}, "", "needs a user"},
		{Options{URI: "chunks://bot:pw@127.0.0.1/", ChannelBinding: "AUTO"}, "", `invalid ChannelBinding "AUTO"`},
		{Options{URI: "chunks://bot:pw@127.0.0.1/", ChannelBinding: "y"}, "", `invalid ChannelBinding "y"`},
	}
	for _, testCase := range cases {
		resolved, err := resolveOptions(testCase.opts)
		if testCase.err != "" {
			if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), testCase.err) {
				t.Fatalf("%+v: got %v, want an ErrConnection saying %q", testCase.opts, err, testCase.err)
			}
			continue
		}
		if err != nil || resolved.channelBinding != testCase.want {
			t.Fatalf("%+v: got %q, %v, want %q", testCase.opts, resolved.channelBinding, err, testCase.want)
		}
	}

	// require over plain TCP fails before the client connects.
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	_, err := Connect(t.Context(), Options{URI: server.URI("bot:secret"), ChannelBinding: ChannelBindingRequire})
	if !errors.Is(err, ErrConnection) || server.AcceptedConns() != 0 {
		t.Fatalf("got %v and %d connections, want an option error before connecting", err, server.AcceptedConns())
	}
}

func TestIntegrationChannelBinding(t *testing.T) {
	server := integration.StartServer(t, "..", integration.ServerConfig{TLS: true, Workers: 4})
	ctx := t.Context()
	admin := connectIntegration(t, server, func(o *Options) { o.CA = server.CAPEM })
	if info := admin.ServerInfo(); !info.Supports("channel_binding") {
		t.Fatalf("got features %q, want channel_binding", info.Features)
	}
	as := func(user, password string, mode ChannelBinding) Options {
		return Options{URI: server.URIAs(user, password), CA: server.CAPEM, ChannelBinding: mode}
	}

	t.Run("TLS 1.3 binds with tls-exporter", func(t *testing.T) {
		for _, mode := range []ChannelBinding{"", ChannelBindingAuto, ChannelBindingRequire} {
			sent, err := loginCapped(t, as(integration.Admin, integration.AdminPassword, mode), tls.VersionTLS13)
			if err != nil || !strings.Contains(sent, "\r\np=tls-exporter,,n=admin,r=") {
				t.Fatalf("%q: got %v, sent %q, want a login bound with tls-exporter", mode, err, sent)
			}
		}
	})

	t.Run("TLS 1.2 binds with tls-server-end-point", func(t *testing.T) {
		sent, err := loginCapped(t, as(integration.Admin, integration.AdminPassword, ""), tls.VersionTLS12)
		if err != nil || !strings.Contains(sent, "\r\np=tls-server-end-point,,n=admin,r=") {
			t.Fatalf("got %v, sent %q, want a login bound with tls-server-end-point", err, sent)
		}
	})

	t.Run("off logs in unbound", func(t *testing.T) {
		sent, err := loginCapped(t, as(integration.Admin, integration.AdminPassword, ChannelBindingOff), tls.VersionTLS13)
		if err != nil || !strings.Contains(sent, "\r\nn,,n=admin,r=") || !strings.Contains(sent, "\r\nc=biws,r=") {
			t.Fatalf("got %v, sent %q, want an unbound login", err, sent)
		}
	})

	t.Run("a user who requires channel binding", func(t *testing.T) {
		if err := admin.CreateUser(ctx, "bound", "bound-password", CreateUserOptions{RequiresChannelBinding: true}); err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		_ = connectIntegration(t, server, func(o *Options) { *o = as("bound", "bound-password", "") }).Close()
		if _, err := loginCapped(t, as("bound", "bound-password", ""), tls.VersionTLS12); err != nil {
			t.Fatalf("bound login on TLS 1.2: %v", err)
		}
		_, err := Connect(ctx, as("bound", "bound-password", ChannelBindingOff))
		if !errors.Is(err, ErrAuth) || !IsCode(err, CodeAuthFailed) {
			t.Fatalf("got %v, want AUTH_FAILED for an unbound login", err)
		}

		users, err := admin.Users(ctx)
		if err != nil {
			t.Fatalf("Users: %v", err)
		}
		requires := make(map[string]bool)
		for _, user := range users {
			requires[user.Name] = user.RequiresChannelBinding
		}
		if !requires["bound"] || requires[integration.Admin] {
			t.Fatalf("got %v, want only bound to require channel binding", requires)
		}

		if err := admin.SetRequiresChannelBinding(ctx, "bound", false); err != nil {
			t.Fatalf("SetRequiresChannelBinding: %v", err)
		}
		_ = connectIntegration(t, server, func(o *Options) { *o = as("bound", "bound-password", ChannelBindingOff) }).Close()
	})

	t.Run("require over plain TCP fails before connecting", func(t *testing.T) {
		plain := integration.StartServer(t, "..", integration.ServerConfig{})
		_, err := Connect(ctx, Options{URI: plain.URI, ChannelBinding: ChannelBindingRequire, ConnectTimeout: 5 * time.Second})
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "needs TLS") {
			t.Fatalf("got %v, want an option error", err)
		}
	})
}

func TestIntegrationChannelBindingRequiredByServer(t *testing.T) {
	server := integration.StartServer(t, "..", integration.ServerConfig{TLS: true, Args: []string{"--auth-channel-binding", "require"}})

	_, err := Connect(t.Context(), Options{URI: server.URI, CA: server.CAPEM, ChannelBinding: ChannelBindingOff, ConnectTimeout: 5 * time.Second})
	var typed *Error
	if !errors.Is(err, ErrAuth) || errors.Is(err, ErrProtocol) || !errors.As(err, &typed) ||
		typed.ServerCode != CodeAuthRequired || typed.Metadata.Reason != "channel_binding" {
		t.Fatalf("got %v, want the server's AUTH_REQUIRED reason=channel_binding", err)
	}

	client := connectIntegration(t, server, func(o *Options) { o.CA = server.CAPEM })
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if _, err := loginCapped(t, Options{URI: server.URI, CA: server.CAPEM}, tls.VersionTLS12); err != nil {
		t.Fatalf("bound login on TLS 1.2: %v", err)
	}
}
