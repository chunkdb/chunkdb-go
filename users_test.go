package chunkdb

import (
	"errors"
	"maps"
	"net"
	"slices"
	"strings"
	"testing"
)

func usersHandler(s *fakeServer, conn net.Conn, command string) {
	switch commandOf(command) {
	case "CREATE USER", "ALTER USER", "DROP USER", "GRANT", "REVOKE":
		writeSimple(conn, "OK")
	case "SHOW USERS":
		writeRaw(conn, respArray(
			respMap("name", respBulk("admin"), "manages_users", respBool(true),
				"grants", respMap("*", respBulk("ADMIN"))),
			// The admin entry has no requires_channel_binding, as an older
			// server lists users.
			respMap("name", respBulk("bot"), "manages_users", respBool(false), "requires_channel_binding", respBool(true),
				"grants", respMap("world", respBulk("WRITE"), "terrain", respBulk("READ"))),
		))
	default:
		genericHandler(s, conn, command)
	}
}

func TestClientUserStatements(t *testing.T) {
	server := newFakeServer(t, withHello(usersHandler))
	client := newTestClient(t, server, func(o *Options) { o.Table = "world"; o.VerifierIterations = 5000 })
	ctx := t.Context()

	verifierParam := func(t *testing.T) {
		t.Helper()
		params := server.lastParams(t)
		if len(params) != 1 {
			t.Fatalf("got %d parameters, want the verifier", len(params))
		}
		if iterations, salt, _, _ := parseVerifier(t, string(params[0])); iterations != 5000 || len(salt) != 16 {
			t.Fatalf("got %d iterations and a %d-byte salt", iterations, len(salt))
		}
		if strings.Contains(string(params[0]), "hunter2") {
			t.Fatal("the password was sent")
		}
	}

	steps := []struct {
		run  func() error
		want string
	}{
		{func() error { return client.CreateUser(ctx, "bot", "hunter2", CreateUserOptions{}) }, "CREATE USER bot VERIFIER $1"},
		{func() error { return client.CreateUser(ctx, "ops", "hunter2", CreateUserOptions{ManagesUsers: true}) },
			"CREATE USER ops VERIFIER $1 MANAGES USERS"},
		{func() error {
			return client.CreateUser(ctx, "svc", "hunter2", CreateUserOptions{ManagesUsers: true, RequiresChannelBinding: true})
		}, "CREATE USER svc VERIFIER $1 MANAGES USERS REQUIRE CHANNEL BINDING"},
		{func() error {
			return client.CreateUser(ctx, "svc", "hunter2", CreateUserOptions{RequiresChannelBinding: true})
		},
			"CREATE USER svc VERIFIER $1 REQUIRE CHANNEL BINDING"},
		{func() error { return client.SetPassword(ctx, "bot", "hunter2") }, "ALTER USER bot VERIFIER $1"},
		{func() error { return client.SetManagesUsers(ctx, "bot", true) }, "ALTER USER bot MANAGES USERS"},
		{func() error { return client.SetManagesUsers(ctx, "bot", false) }, "ALTER USER bot NO MANAGES USERS"},
		{func() error { return client.SetRequiresChannelBinding(ctx, "bot", true) }, "ALTER USER bot REQUIRE CHANNEL BINDING"},
		{func() error { return client.SetRequiresChannelBinding(ctx, "bot", false) }, "ALTER USER bot NO REQUIRE CHANNEL BINDING"},
		{func() error { return client.Grant(ctx, RightRead, AllTables, "bot") }, "GRANT READ ON * TO bot"},
		{func() error { return client.Grant(ctx, RightWrite, "", "bot") }, "GRANT WRITE ON world TO bot"},
		{func() error { return client.Revoke(ctx, RightAdmin, "terrain", "bot") }, "REVOKE ADMIN ON terrain FROM bot"},
		{func() error { return client.DropUser(ctx, "bot") }, "DROP USER bot"},
	}
	for _, step := range steps {
		if err := step.run(); err != nil {
			t.Fatalf("%s: %v", step.want, err)
		}
		if got := server.lastCommand(t); got != step.want {
			t.Fatalf("got %q, want %q", got, step.want)
		}
		if strings.Contains(step.want, "VERIFIER") {
			verifierParam(t)
		} else if len(server.lastParams(t)) != 0 {
			t.Fatalf("%s: got parameters", step.want)
		}
	}

	users, err := client.Users(ctx)
	if err != nil {
		t.Fatalf("Users: %v", err)
	}
	want := []User{
		{Name: "admin", ManagesUsers: true, Grants: map[string]Right{"*": RightAdmin}},
		{Name: "bot", RequiresChannelBinding: true, Grants: map[string]Right{"world": RightWrite, "terrain": RightRead}},
	}
	if !slices.EqualFunc(users, want, func(a, b User) bool {
		return a.Name == b.Name && a.ManagesUsers == b.ManagesUsers && a.RequiresChannelBinding == b.RequiresChannelBinding && maps.Equal(a.Grants, b.Grants)
	}) {
		t.Fatalf("got %+v, want %+v", users, want)
	}
}

func TestUserVerifierAndRightsWire(t *testing.T) {
	grantMap := respMap("*", respBulk("READ"), "tenant_*", respBulk("WRITE"), "world", respBulk("ADMIN"))
	user := respMap("name", respBulk("bot"), "manages_users", respBool(false), "requires_channel_binding", respBool(true),
		"verifiers", respInt(2), "grants", grantMap, "server_rights", respArray(respBulk("MONITOR"), respBulk("BACKUP"), respBulk("REPLICATION")))
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, command string) {
		if command == "SHOW USERS" {
			writeRaw(conn, respArray(user))
			return
		}
		usersHandler(s, conn, command)
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	verifier, err := ComputeVerifierWithSalt("fixture", []byte("0123456789abcdef"), DefaultVerifierIterations)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		call   func() error
		line   string
		params int
	}{
		{func() error {
			return c.CreateUserWithVerifier(ctx, "bot", verifier, CreateUserOptions{RequiresChannelBinding: true}, IfNotExists)
		}, "CREATE USER IF NOT EXISTS bot VERIFIER $1 REQUIRE CHANNEL BINDING", 1},
		{func() error { return c.SetVerifier(ctx, "bot", verifier) }, "ALTER USER bot VERIFIER $1", 1},
		{func() error { return c.GrantRights(ctx, AllTables, "bot", RightRead, RightBackup) }, "GRANT READ, BACKUP ON * TO bot", 0},
		{func() error { return c.RevokeRights(ctx, AllTables, "bot", RightAdmin, RightMonitor) }, "REVOKE ADMIN, MONITOR ON * FROM bot", 0},
	} {
		if err := tc.call(); err != nil {
			t.Fatal(tc.line, err)
		}
		if got := server.lastCommand(t); got != tc.line {
			t.Fatalf("got %q, want %q", got, tc.line)
		}
		if params := server.lastParams(t); len(params) != tc.params || (tc.params == 1 && string(params[0]) != verifier) {
			t.Fatalf("wrong parameters for %s", tc.line)
		}
	}
	users, err := c.Users(ctx)
	if err != nil || len(users) != 1 || users[0].Name != "bot" || users[0].Verifiers != 2 || !users[0].RequiresChannelBinding ||
		!maps.Equal(users[0].Grants, map[string]Right{"*": RightRead, "tenant_*": RightWrite, "world": RightAdmin}) ||
		!slices.Equal(users[0].ServerRights, []Right{RightMonitor, RightBackup, RightReplication}) {
		t.Fatal(users, err)
	}
	sent := len(server.commands())
	for _, err := range []error{
		c.GrantRights(ctx, AllTables, "bot"),
		c.GrantRights(ctx, "tenant_*", "bot", RightRead, RightReplication),
		c.RevokeRights(ctx, AllTables, "bot", RightRead, Right("ALL")),
		c.SetVerifier(ctx, "bot", "fixture"),
	} {
		if !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
	if len(server.commands()) != sent {
		t.Fatal("an invalid request reached the server")
	}
}

func TestClientUserStatementsValidateBeforeSending(t *testing.T) {
	server := newFakeServer(t, withHello(usersHandler))
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	for name, run := range map[string]func() error{
		"user name":       func() error { return client.CreateUser(ctx, "Bot", "pw", CreateUserOptions{}) },
		"password user":   func() error { return client.SetPassword(ctx, "a b", "pw") },
		"manages user":    func() error { return client.SetManagesUsers(ctx, "", true) },
		"binding user":    func() error { return client.SetRequiresChannelBinding(ctx, "x-y", true) },
		"drop user":       func() error { return client.DropUser(ctx, "bot;") },
		"right":           func() error { return client.Grant(ctx, Right("ALL"), "world", "bot") },
		"table":           func() error { return client.Grant(ctx, RightRead, "World", "bot") },
		"grantee":         func() error { return client.Revoke(ctx, RightRead, "world", "TO") },
		"lowercase right": func() error { return client.Revoke(ctx, Right("read"), "world", "bot") },
	} {
		if err := run(); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%s: got %v, want a request error", name, err)
		}
	}
	if got := server.commands(); len(got) != 1 {
		t.Fatalf("got %q, want HELLO alone", got)
	}
}

func TestClientPermissionDeniedIsTyped(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
		switch commandOf(command) {
		case "SHOW USERS":
			writeServerError(conn, "ERR PERMISSION_DENIED MANAGES USERS")
		case "CREATE TABLE":
			writeServerError(conn, "ERR PERMISSION_DENIED ADMIN on *")
		default:
			writeServerError(conn, "ERR PERMISSION_DENIED WRITE on world")
		}
	}))
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	cases := []struct {
		err     error
		right   string
		table   string
		command string
	}{
		{func() error { _, err := client.Do(ctx, "DELETE BLOCK 0 0 FROM world"); return err }(), "WRITE", "world", "DELETE BLOCK"},
		{func() error { _, err := client.Users(ctx); return err }(), "MANAGES USERS", "", "SHOW USERS"},
		{client.CreateTable(ctx, "t", TableSpec{Columns: []ColumnDef{{Name: "id", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2}),
			"ADMIN", "*", "CREATE TABLE"},
	}
	for _, testCase := range cases {
		err := testCase.err
		if !errors.Is(err, ErrPermissionDenied) || !errors.Is(err, ErrServer) || errors.Is(err, ErrAuth) {
			t.Fatalf("got %v, want ErrPermissionDenied and ErrServer", err)
		}
		var denied *PermissionDeniedError
		if !errors.As(err, &denied) || denied.Right != testCase.right || denied.Table != testCase.table {
			t.Fatalf("got %+v, want %s on %q", denied, testCase.right, testCase.table)
		}
		var typed *Error
		if !errors.As(err, &typed) || typed.ServerCode != CodePermissionDenied || typed.Command != testCase.command {
			t.Fatalf("got %+v", typed)
		}
		if !strings.Contains(err.Error(), "permission denied") {
			t.Fatalf("got %q", err)
		}
	}

	// Other server errors are not permission errors.
	if err := (&Error{Kind: KindServer, ServerCode: CodeNoTable}); errors.Is(err, ErrPermissionDenied) {
		t.Fatal("NO_TABLE matches ErrPermissionDenied")
	}
}

func TestClientUserStatementsRefuseEmptyPassword(t *testing.T) {
	server := newFakeServer(t, withHello(usersHandler))
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	before := len(server.commands())
	for name, run := range map[string]func() error{
		"CreateUser":  func() error { return client.CreateUser(ctx, "bot", "", CreateUserOptions{}) },
		"SetPassword": func() error { return client.SetPassword(ctx, "bot", "") },
	} {
		if err := run(); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "empty password") {
			t.Errorf("%s with an empty password = %v", name, err)
		}
	}
	if got := len(server.commands()); got != before {
		t.Fatalf("sent %d statements, want none", got-before)
	}
}
