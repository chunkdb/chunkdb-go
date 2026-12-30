package chunkdb

import (
	"fmt"
	"strings"
	"testing"
)

func TestGroupLoginsByCredentials(t *testing.T) {
	client := func(user, password string) *Client {
		c := &Client{}
		c.opts.uri.User, c.opts.uri.Password = user, password
		return c
	}
	g, err := newGroupState(GroupOptions{}, resolvedOptions{tls: true, uri: URI{User: "app"}})
	if err != nil {
		t.Fatal(err)
	}
	old, same, next := client("app", "first-secret"), client("app", "first-secret"), client("app", "first-secret")
	l := g.loginsOf(old)
	next.opts.uri.Password = "second-secret" // As RotatePassword does.
	if g.loginsOf(same) != l || g.loginsOf(next) == l || g.loginsOf(client("ap", "pfirst-secret")) == l {
		t.Fatal("the answers do not belong to one user and password")
	}
	g.noteLogin(l, "a:4242", nil, &Error{ServerCode: CodeAuthFailed})
	if _, refused := g.refusal(l, "a:4242"); !refused {
		t.Fatal("the refusal is forgotten")
	}
	if _, refused := g.refusal(g.loginsOf(next), "a:4242"); refused {
		t.Fatal("the refusal of one password counts for another")
	}
	if text := fmt.Sprintf("%+v %q", g, fmt.Sprint(g.logins)); strings.Contains(text, "-secret") {
		t.Fatal("the group keeps a password")
	}
}
