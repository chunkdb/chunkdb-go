package integration_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationUsers(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	ctx := t.Context()
	admin := testclient.Connect(t, server, nil)
	createTable(t, admin, "world", typesSpec)
	if _, err := admin.SetBlock(ctx, "world", 1, 1, chunkdb.Record{"id": 7}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}

	if err := admin.CreateUser(ctx, "bot", "bot:p@ss", chunkdb.CreateUserOptions{}); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if err := admin.Grant(ctx, chunkdb.RightRead, "world", "bot"); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	// A verifier computed for a raw statement.
	verifier, err := chunkdb.ComputeVerifier("ops-password", 0)
	if err != nil {
		t.Fatalf("ComputeVerifier: %v", err)
	}
	if _, err := admin.Do(ctx, "CREATE USER ops VERIFIER $1 MANAGES USERS", []byte(verifier)); err != nil {
		t.Fatalf("CREATE USER: %v", err)
	}
	_ = testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("ops", "ops-password") }).Close()

	users, err := admin.Users(ctx)
	if err != nil {
		t.Fatalf("Users: %v", err)
	}
	byName := make(map[string]chunkdb.User)
	for _, user := range users {
		byName[user.Name] = user
	}
	if got := byName["admin"]; !got.ManagesUsers || got.Grants[chunkdb.AllTables] != chunkdb.RightAdmin {
		t.Fatalf("got admin %+v", got)
	}
	if got := byName["bot"]; got.ManagesUsers || len(got.Grants) != 1 || got.Grants["world"] != chunkdb.RightRead {
		t.Fatalf("got bot %+v", got)
	}
	if got := byName["ops"]; !got.ManagesUsers || len(got.Grants) != 0 {
		t.Fatalf("got ops %+v", got)
	}

	bot := testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("bot", "bot:p@ss") + "world" })
	if got, err := bot.GetBlock(ctx, "", 1, 1, "id"); err != nil || got["id"] != uint64(7) {
		t.Fatalf("GetBlock: %v, %v", got, err)
	}
	_, err = bot.SetBlock(ctx, "", 1, 1, chunkdb.Record{"id": 8})
	var denied *chunkdb.PermissionDeniedError
	if !errors.As(err, &denied) || denied.Right != "WRITE" || denied.Table != "world" ||
		!errors.Is(err, chunkdb.ErrPermissionDenied) || denied.Err.Metadata.Reason != "permission_denied" {
		t.Fatalf("got %v, want PERMISSION_DENIED WRITE on world", err)
	}
	if _, err := bot.Users(ctx); !errors.As(err, &denied) || denied.Right != "MANAGES USERS" ||
		denied.Table != "" || denied.Err.Metadata.Reason != "permission_denied" {
		t.Fatalf("got %v, want PERMISSION_DENIED MANAGES USERS", err)
	}
	if err := bot.CreateUser(ctx, "other", "pw", chunkdb.CreateUserOptions{}); !errors.Is(err, chunkdb.ErrPermissionDenied) {
		t.Fatalf("got %v, want ErrPermissionDenied", err)
	}

	// A user changes their own password; the connection stays logged in.
	if err := bot.SetPassword(ctx, "bot", "new password"); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}
	_ = testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("bot", "new password") }).Close()
	if _, err := chunkdb.Connect(ctx, chunkdb.Options{URI: server.URIAs("bot", "bot:p@ss")}); !chunkdb.IsCode(err, chunkdb.CodeAuthFailed) {
		t.Fatalf("got %v, want the old password refused", err)
	}

	// Rights apply from the next statement; no right at all hides the table.
	if err := admin.Grant(ctx, chunkdb.RightWrite, "world", "bot"); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := bot.SetBlock(ctx, "", 1, 1, chunkdb.Record{"id": 8}); err != nil {
		t.Fatalf("SetBlock after GRANT WRITE: %v", err)
	}
	if err := admin.Revoke(ctx, chunkdb.RightRead, "world", "bot"); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, err := bot.GetBlock(ctx, "", 1, 1); !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
		t.Fatalf("got %v, want NO_TABLE after REVOKE READ", err)
	}

	if err := admin.SetManagesUsers(ctx, "bot", true); err != nil {
		t.Fatalf("SetManagesUsers: %v", err)
	}
	if _, err := bot.Users(ctx); err != nil {
		t.Fatalf("Users as a user who manages users: %v", err)
	}
	if err := admin.SetManagesUsers(ctx, "bot", false); err != nil {
		t.Fatalf("SetManagesUsers: %v", err)
	}
	if err := admin.DropUser(ctx, "bot"); err != nil {
		t.Fatalf("DropUser: %v", err)
	}
	if _, err := chunkdb.Connect(ctx, chunkdb.Options{URI: server.URIAs("bot", "new password")}); !chunkdb.IsCode(err, chunkdb.CodeAuthFailed) {
		t.Fatalf("got %v, want a dropped user refused", err)
	}
	if err := admin.Grant(ctx, chunkdb.RightRead, chunkdb.AllTables, "nobody"); !errors.Is(err, chunkdb.ErrServer) {
		t.Fatalf("got %v, want a server error for an unknown user", err)
	}
}

// nextCatalogEvent skips progress events, which carry no change.
func nextCatalogEvent(t *testing.T, w *chunkdb.Watch) *chunkdb.CatalogEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		event, err := w.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		switch event := event.(type) {
		case *chunkdb.ProgressEvent:
			continue
		case *chunkdb.CatalogEvent:
			return event
		default:
			t.Fatalf("unexpected catalog watch event %#v", event)
		}
	}
}

// catalogEntryOf waits for the entry of kind and name, skipping other events.
func catalogEntryOf(t *testing.T, w *chunkdb.Watch, kind, name string) chunkdb.CatalogChange {
	t.Helper()
	for {
		for _, change := range nextCatalogEvent(t, w).Events {
			if *change.Kind == kind && *change.Name == name {
				return change
			}
		}
	}
}

func TestIntegrationWatchCatalog(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 2})
	ctx := t.Context()
	admin := testclient.Connect(t, server, nil)
	if !admin.ServerInfo().Supports("watch_catalog") {
		t.Fatal("the server does not advertise watch_catalog")
	}
	createTable(t, admin, "catalog_before", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	watch, err := admin.WatchCatalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()

	whole := nextCatalogEvent(t, watch)
	if whole.Position.Epoch != watch.Start().Epoch {
		t.Fatalf("whole catalog at %+v, watch started at %+v", whole.Position, watch.Start())
	}
	seen := map[string]bool{}
	for _, change := range whole.Events {
		if *change.Action != "create" {
			t.Fatalf("the whole catalog holds %s", *change.Action)
		}
		switch *change.Kind {
		case "table":
			schema, err := change.TableSchema()
			if err != nil || schema.Table != *change.Name {
				t.Fatalf("%+v %v", schema, err)
			}
		case "user":
			user, err := change.UserData()
			if err != nil || user.Name != *change.Name {
				t.Fatalf("%+v %v", user, err)
			}
		}
		seen[*change.Kind+" "+*change.Name] = true
	}
	if !seen["table catalog_before"] || !seen["user "+integration.Admin] {
		t.Fatalf("the whole catalog lacks the table or the admin: %v", seen)
	}

	createTable(t, admin, "catalog_after", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	created := nextCatalogEvent(t, watch)
	if created.User == nil || *created.User != integration.Admin || len(created.Events) == 0 || *created.Events[0].Action != "create" || *created.Events[0].Name != "catalog_after" {
		t.Fatalf("%+v", created)
	}
	if created.Position.Revision <= whole.Position.Revision {
		t.Fatalf("revision %d does not follow %d", created.Position.Revision, whole.Position.Revision)
	}
	if err := admin.CreateSlot(ctx, "catalog_after", "consumer"); err != nil {
		t.Fatal(err)
	}
	slotEntry := catalogEntryOf(t, watch, "slot", "consumer")
	slot, err := slotEntry.SlotData()
	if err != nil || *slotEntry.Action != "create" || *slotEntry.Table != "catalog_after" || slot.Filters == nil {
		t.Fatalf("%+v %v", slot, err)
	}
	if err := admin.DropTable(ctx, "catalog_before"); err != nil {
		t.Fatal(err)
	}
	dropped := catalogEntryOf(t, watch, "table", "catalog_before")
	if schema, err := dropped.TableSchema(); *dropped.Action != "drop" || schema != nil || err != nil {
		t.Fatalf("%+v %+v %v", dropped, schema, err)
	}
	if err := watch.Close(); err != nil {
		t.Fatal(err)
	}
	if err := admin.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationRotatePasswordAndUserLimits(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	ctx := t.Context()
	admin := testclient.Connect(t, server, nil)
	if err := admin.CreateUser(ctx, "rot", "old-password", chunkdb.CreateUserOptions{}); err != nil {
		t.Fatal(err)
	}
	rot := testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("rot", "old-password") })
	if err := rot.RotatePassword(ctx, "new-password"); err != nil {
		t.Fatal(err)
	}
	if rot.URI().Password != "new-password" {
		t.Fatal("the client keeps the old password")
	}
	for _, password := range []string{"old-password", "new-password"} {
		_ = testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("rot", password) }).Close()
	}
	if err := rot.DropOldVerifier(ctx, "rot"); err != nil {
		t.Fatal(err)
	}
	if c, err := chunkdb.ConnectURI(ctx, server.URIAs("rot", "old-password")); err == nil {
		_ = c.Close()
		t.Fatal("the old password still logs in")
	}
	if err := rot.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	one, off := uint64(1), uint64(0)
	if err := admin.SetUserLimits(ctx, "rot", chunkdb.UserLimits{MaxConnections: &one}); err != nil {
		t.Fatal(err)
	}
	if c, err := chunkdb.ConnectURI(ctx, server.URIAs("rot", "new-password")); err == nil {
		_ = c.Close()
		t.Fatal("a second connection passed max_connections = 1")
	}
	if err := admin.SetUserLimits(ctx, "rot", chunkdb.UserLimits{MaxConnections: &off, StatementsPerSec: &off}); err != nil {
		t.Fatal(err)
	}
	_ = testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("rot", "new-password") }).Close()
}

func TestIntegrationVerifierRotationAndServerRights(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	ctx := t.Context()
	admin := testclient.Connect(t, server, nil)
	old, err := chunkdb.ComputeVerifier("old-password", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Do(ctx, "CREATE USER rot VERIFIER $1", []byte(old)); err != nil {
		t.Fatal(err)
	}
	salt, iterations, err := chunkdb.ParseVerifier(old)
	if err != nil || len(salt) != 16 || iterations != chunkdb.DefaultVerifierIterations {
		t.Fatalf("%v %d %v", salt, iterations, err)
	}
	next, err := chunkdb.ComputeVerifierWithSalt("new-password", salt, iterations)
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.AddVerifier(ctx, "rot", next); err != nil {
		t.Fatal(err)
	}
	for _, password := range []string{"old-password", "new-password"} {
		_ = testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("rot", password) }).Close()
	}
	verifiers := func() int {
		users, err := admin.Users(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, user := range users {
			if user.Name == "rot" {
				return user.Verifiers
			}
		}
		t.Fatal("user rot missing")
		return 0
	}
	if n := verifiers(); n != 2 {
		t.Fatalf("verifiers = %d", n)
	}
	other, _ := chunkdb.ComputeVerifier("other-password", 0)
	if err := admin.AddVerifier(ctx, "rot", other); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("a third verifier with another salt: %v", err)
	}
	if err := admin.DropOldVerifier(ctx, "rot"); err != nil {
		t.Fatal(err)
	}
	if n := verifiers(); n != 1 {
		t.Fatalf("verifiers = %d", n)
	}
	if c, err := chunkdb.ConnectURI(ctx, server.URIAs("rot", "old-password")); err == nil {
		_ = c.Close()
		t.Fatal("the old password still logs in")
	}
	if _, err := chunkdb.ComputeVerifierWithSalt("p", salt[:8], iterations); err == nil {
		t.Fatal("accepted a short salt")
	}
	if _, _, err := chunkdb.ParseVerifier("SCRAM-SHA-256$4096:bad$x:y"); err == nil {
		t.Fatal("parsed a broken verifier")
	}

	rot := testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("rot", "new-password") })
	_, err = rot.Metrics(ctx)
	var denied *chunkdb.PermissionDeniedError
	if !errors.As(err, &denied) || !reflect.DeepEqual(denied.Rights, []string{"MONITOR", "ADMIN"}) || denied.Table != "*" {
		t.Fatalf("%#v %v", denied, err)
	}
	if err := admin.Grant(ctx, chunkdb.RightMonitor, chunkdb.AllTables, "rot"); err != nil {
		t.Fatal(err)
	}
	if _, err := rot.Metrics(ctx); err != nil {
		t.Fatalf("MONITOR does not read metrics: %v", err)
	}
	if err := admin.Grant(ctx, chunkdb.RightBackup, "world", "rot"); !errors.Is(err, chunkdb.ErrProtocol) {
		t.Fatalf("a server right on a table: %v", err)
	}
	if err := admin.Grant(ctx, chunkdb.RightRead, "tenant1_*", "rot"); err != nil {
		t.Fatal(err)
	}
	createTable(t, admin, "tenant1_map", chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2, Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}})
	if _, err := rot.GetBlock(ctx, "tenant1_map", 0, 0); err != nil {
		t.Fatalf("a prefix grant does not cover a new table: %v", err)
	}
	users, err := admin.Users(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, user := range users {
		if user.Name == "rot" && (!slices.Equal(user.ServerRights, []chunkdb.Right{chunkdb.RightMonitor}) || user.Grants["tenant1_*"] != chunkdb.RightRead) {
			t.Fatalf("%+v", user)
		}
	}
	if err := admin.Revoke(ctx, chunkdb.RightMonitor, chunkdb.AllTables, "rot"); err != nil {
		t.Fatal(err)
	}
}
