package chunkdb

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestConnectionGuidancePreservesCauses(t *testing.T) {
	c, err := NewClient(Options{ConnectTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cause := &net.OpError{Op: "dial", Net: "tcp", Err: fmt.Errorf("connect: %w", syscall.ECONNREFUSED)}
	refused := c.wrapDialError(t.Context(), t.Context(), "localhost:4242", cause)
	var network *net.OpError
	if !errors.Is(refused, ErrConnection) || !errors.Is(refused, syscall.ECONNREFUSED) || !errors.As(refused, &network) || network != cause || !strings.Contains(refused.Message, "start the server") || !strings.Contains(refused.Message, "localhost:4242") {
		t.Fatal(refused)
	}
	deadline, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	timedOut := c.wrapDialError(t.Context(), deadline, "localhost:4242", context.DeadlineExceeded)
	if !errors.Is(timedOut, ErrTimeout) || !errors.Is(timedOut, context.DeadlineExceeded) || !strings.Contains(timedOut.Message, "ConnectTimeout") || !strings.Contains(timedOut.Message, "localhost:4242") {
		t.Fatal(timedOut)
	}
	commandTimeout := (callDeadline{parent: t.Context(), ctx: deadline, command: "SET BLOCK", timeout: time.Second}).err()
	if !errors.Is(commandTimeout, ErrTimeout) || !errors.Is(commandTimeout, context.DeadlineExceeded) || commandTimeout.Command != "SET BLOCK" || !strings.Contains(commandTimeout.Message, "CommandTimeout") || !strings.Contains(commandTimeout.Message, "unknown outcome") {
		t.Fatal(commandTimeout)
	}
}

func TestConnectionGuidanceTLSMismatch(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(2 * time.Second))
		// Read the client's TLS record before closing, so unread input cannot
		// turn the intended plaintext response into a TCP reset.
		var header [5]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		if _, err := io.ReadFull(conn, make([]byte, binary.BigEndian.Uint16(header[3:]))); err != nil {
			return
		}
		conn.Write([]byte("plain listener\r\n"))
	}()
	_, err = Connect(t.Context(), Options{URI: "chunks://" + listener.Addr().String() + "/", ConnectTimeout: 2 * time.Second})
	<-done
	var record tls.RecordHeaderError
	if !errors.Is(err, ErrTLS) || !errors.As(err, &record) || !strings.Contains(err.Error(), "TLS listener") || !strings.Contains(err.Error(), "trusted CA") {
		t.Fatal(err)
	}
}

func TestConnectionGuidancePlainHelloClosed(t *testing.T) {
	s := newFakeServer(t, func(_ *fakeServer, conn net.Conn, _ string) { conn.Close() })
	_, err := Connect(t.Context(), Options{URI: s.uri("")})
	if !errors.Is(err, ErrConnection) || !errors.Is(err, io.EOF) || !strings.Contains(err.Error(), "chunk:// needs a plain listener") || !strings.Contains(err.Error(), "chunks:// needs TLS") {
		t.Fatal(err)
	}
}

func TestTypedServerErrorsPreserveGuidance(t *testing.T) {
	for _, message := range []string{"WRITE on world; ask an administrator to grant this right", "MANAGES USERS; ask an administrator to grant this right"} {
		err := replyError(PhaseResponse, "SET BLOCK", Reply{Kind: ReplyError, Code: CodePermissionDenied, Message: message})
		var permission *PermissionDeniedError
		var underlying *Error
		wantRight, wantTable := "WRITE", "world"
		if strings.HasPrefix(message, "MANAGES USERS") {
			wantRight, wantTable = "MANAGES USERS", ""
		}
		if !errors.As(err, &permission) || !errors.As(err, &underlying) || !errors.Is(err, ErrPermissionDenied) || permission.Right != wantRight || permission.Table != wantTable || underlying.ServerMessage != message || !strings.Contains(err.Error(), "ask an administrator") {
			t.Fatal(err)
		}
	}
	err := replyError(PhaseResponse, "SET CHUNK", Reply{Kind: ReplyError, Code: CodeSchemaMismatch, Message: "current=7 schema changed; DESCRIBE the table and re-encode the chunk"})
	var schema *SchemaMismatchError
	if !errors.As(err, &schema) || schema.Current != 7 || !errors.Is(err, ErrSchemaMismatch) || !strings.Contains(err.Error(), "re-encode the chunk") {
		t.Fatal(err)
	}
}

func TestConnectionGuidanceUserWithoutPassword(t *testing.T) {
	for _, opts := range []Options{{URI: "chunk://admin@127.0.0.1:4242/"}, {User: "admin"}} {
		_, err := NewClient(opts)
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "user admin has no password") || !strings.Contains(err.Error(), "chunk://admin:PASSWORD@host:4242/") {
			t.Errorf("NewClient(%+v) = %v", opts, err)
		}
	}
}

func TestUnknownColumnGuidance(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)
	_, err := client.SetBlock(t.Context(), "world", 0, 0, Record{"colour": 1})
	if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "table world has no column colour; Describe lists its columns") {
		t.Fatal(err)
	}
	schema := worldSchema()
	form, err := EncodeChunk(schema, NewChunk(schema))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeChunk(schema, form, "colour"); err == nil || !strings.Contains(err.Error(), "has no column colour; Describe lists its columns") {
		t.Fatal(err)
	}
}

func TestConnectionGuidanceUserWithoutPasswordKeepsTLS(t *testing.T) {
	for _, opts := range []Options{{URI: "chunks://admin@127.0.0.1:4242/"}, {User: "admin", TLS: true}} {
		_, err := NewClient(opts)
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "chunks://admin:PASSWORD@host:4242/") {
			t.Errorf("NewClient(%+v) = %v", opts, err)
		}
	}
}

func TestValueRangeGuidance(t *testing.T) {
	cases := map[ColumnType]struct {
		value any
		want  string
	}{
		TypeUint(8):  {300, "300 is out of range; u8 holds 0 to 255"},
		TypeUint(64): {-1, "-1 is out of range; u64 holds 0 to 18446744073709551615"},
		TypeInt(8):   {-129, "-129 is out of range; i8 holds -128 to 127"},
		TypeF32():    {1e39, "f32 holds magnitudes up to 3.4028234663852886e+38, use f64 for more"},
	}
	for columnType, c := range cases {
		_, err := normalize("tile", columnType, c.value)
		if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), c.want) {
			t.Errorf("normalize(%v, %v) = %v, want %q", columnType, c.value, err, c.want)
		}
	}
}

func TestPermissionDeniedUsesStructuredScopeAndIgnoresCompoundLegacyText(t *testing.T) {
	for _, tc := range []struct {
		wire, right, table string
		rights             []string
	}{
		{
			"-ERR PERMISSION_DENIED reason=watch_access_lost right=MANAGES%20USERS table= MONITOR or ADMIN on *, and MANAGES USERS for a watch that shows users\r\n",
			"MANAGES USERS", "", []string{"MANAGES USERS"},
		},
		{
			"-ERR PERMISSION_DENIED right=MANAGES%20USERS%20or%20%28BACKUP%20and%20ADMIN%29 table=* authorization syntax can change\r\n",
			"MANAGES USERS or (BACKUP and ADMIN)", "*", []string{"MANAGES USERS", "(BACKUP and ADMIN)"},
		},
		{
			"-ERR PERMISSION_DENIED right=MANAGES%20USERS%20or%20ADMIN%20on%20*%20or%20%28BACKUP%20and%20ADMIN%20on%20table%29 table=land authorization syntax can change\r\n",
			"MANAGES USERS or ADMIN on * or (BACKUP and ADMIN on table)", "land", []string{"MANAGES USERS", "ADMIN on *", "(BACKUP and ADMIN on table)"},
		},
		{
			"-ERR PERMISSION_DENIED MONITOR or ADMIN on *, and MANAGES USERS for a watch that shows users; ask an administrator\r\n",
			"", "", nil,
		},
		{
			"-ERR PERMISSION_DENIED MONITOR or ADMIN on *; ask an administrator\r\n",
			"MONITOR or ADMIN", "*", []string{"MONITOR", "ADMIN"},
		},
	} {
		err := replyError(PhaseResponse, "WATCH", readOne(t, tc.wire))
		var denied *PermissionDeniedError
		if !errors.Is(err, ErrPermissionDenied) || !errors.As(err, &denied) ||
			denied.Right != tc.right || denied.Table != tc.table || !slices.Equal(denied.Rights, tc.rights) {
			t.Fatalf("%s: got %+v", tc.wire, denied)
		}
		if tc.right == "" && !strings.Contains(err.Error(), "ask an administrator") {
			t.Fatalf("lost server guidance: %v", err)
		}
	}
}

func TestMalformedPermissionScopeRetainsServerError(t *testing.T) {
	const message = "permission refused; ask an administrator"
	for _, keys := range []string{
		"right=READ%20or%20or%20WRITE table=world",
		"right=READ%20or%20%28WRITE table=world",
		"right=READ%29 table=world",
		"right=READ%20and%20%28%29 table=world",
		"right=READ%20or%20 table=world",
		"right=READ table=not%20a%20table",
	} {
		err := replyError(PhaseResponse, "GET BLOCK", readOne(t, "-ERR PERMISSION_DENIED "+keys+" "+message+"\r\n"))
		var denied *PermissionDeniedError
		var underlying *Error
		if !errors.As(err, &denied) || !errors.As(err, &underlying) || !errors.Is(err, ErrPermissionDenied) ||
			denied.Right != "" || denied.Table != "" || denied.Rights != nil ||
			underlying.ServerMessage != message || len(underlying.ServerKeys) != 2 || err.Error() != underlying.Error() {
			t.Fatalf("%s: got %+v", keys, err)
		}
	}
}
