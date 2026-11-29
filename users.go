package chunkdb

import (
	"context"
	"encoding/base64"
	"strconv"
	"strings"
)

// Right is a user's right on a table. Rights are ordered: [RightAdmin]
// includes [RightWrite], which includes [RightRead].
type Right string

const (
	// RightRead reads blocks, chunks and areas, scans and DESCRIBE.
	RightRead Right = "READ"
	// RightWrite also writes blocks and chunks.
	RightWrite Right = "WRITE"
	// RightAdmin also alters and drops the table; on [AllTables] it creates
	// tables and reads metrics.
	RightAdmin Right = "ADMIN"
	// RightMonitor reads server status: SHOW METRICS, SHOW STATUS, every
	// user's connections, and table stats and slots of every table. It is a
	// server right, granted on [AllTables] only, as are the next two.
	RightMonitor Right = "MONITOR"
	// RightBackup takes backups.
	RightBackup Right = "BACKUP"
	// RightReplication follows the change feed of every table for replication.
	RightReplication Right = "REPLICATION"
)

// AllTables in [Client.Grant] and [Client.Revoke] stands for every table,
// those created later included.
const AllTables = "*"

// User is one user as [Client.Users] lists it.
type User struct {
	Name         string
	ManagesUsers bool
	// RequiresChannelBinding reports that the user logs in only with a login
	// bound to its TLS connection; false from a server that does not show it.
	RequiresChannelBinding bool
	// Grants maps a table name, a prefix such as "tenant1_*", or [AllTables]
	// to the user's right on it.
	Grants map[string]Right
	// ServerRights are the user's server rights: [RightMonitor],
	// [RightBackup] and [RightReplication].
	ServerRights []Right
	// Verifiers is 2 between [Client.AddVerifier] and
	// [Client.DropOldVerifier], else 1; 0 from a server that does not show it.
	Verifiers int
}

// CreateUserOptions configure [Client.CreateUser] and [Client.CreateUserWithVerifier].
type CreateUserOptions struct {
	// ManagesUsers lets the user create, change and drop users and grant and
	// revoke rights.
	ManagesUsers bool
	// RequiresChannelBinding lets the user log in only with a login bound to
	// its TLS connection ([Options.ChannelBinding]).
	RequiresChannelBinding bool
}

// CreateUser creates a user with password. The client computes the user's
// SCRAM verifier ([ComputeVerifier], [Options.VerifierIterations]) and sends
// only that; the server never receives the password. It needs MANAGES USERS.
// An empty password returns an [ErrProtocol] error before a request is sent.
// With [IfNotExists] an existing user is left as it is, password included.
func (c *Client) CreateUser(ctx context.Context, name, password string, opts CreateUserOptions, guard ...Guard) error {
	const command = "CREATE USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	if password == "" {
		return requestErrorf(command, "empty password; a user logs in with a password")
	}
	verifier, err := ComputeVerifier(password, c.opts.verifierIterations)
	if err != nil {
		return annotate(command, err)
	}
	return c.createUser(ctx, name, verifier, opts, clause)
}

// CreateUserWithVerifier creates a user from an existing SCRAM verifier. It
// takes the same options and [IfNotExists] guard as [Client.CreateUser].
func (c *Client) CreateUserWithVerifier(ctx context.Context, name, verifier string, opts CreateUserOptions, guard ...Guard) error {
	const command = "CREATE USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	if _, _, err := ParseVerifier(verifier); err != nil {
		return annotate(command, err)
	}
	return c.createUser(ctx, name, verifier, opts, clause)
}

func (c *Client) createUser(ctx context.Context, name, verifier string, opts CreateUserOptions, clause string) error {
	statement := "CREATE USER" + clause + " " + name + " VERIFIER $1"
	if opts.ManagesUsers {
		statement += " MANAGES USERS"
	}
	if opts.RequiresChannelBinding {
		statement += " REQUIRE CHANNEL BINDING"
	}
	return c.userStatement(ctx, statement, []byte(verifier))
}

// SetPassword changes the password of a user, sending a new verifier as
// [Client.CreateUser] does. A user may change their own password; another
// user's needs MANAGES USERS. Connections already logged in stay logged in.
// An empty password returns an [ErrProtocol] error before a request is sent.
func (c *Client) SetPassword(ctx context.Context, name, password string) error {
	const command = "ALTER USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	if password == "" {
		return requestErrorf(command, "empty password; a user logs in with a password")
	}
	verifier, err := ComputeVerifier(password, c.opts.verifierIterations)
	if err != nil {
		return annotate(command, err)
	}
	return c.userStatement(ctx, "ALTER USER "+name+" VERIFIER $1", []byte(verifier))
}

// SetVerifier replaces all of the user's verifiers with one SCRAM verifier.
// It has the same permission requirements as [Client.SetPassword].
func (c *Client) SetVerifier(ctx context.Context, name, verifier string) error {
	const command = "ALTER USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	if _, _, err := ParseVerifier(verifier); err != nil {
		return annotate(command, err)
	}
	return c.userStatement(ctx, "ALTER USER "+name+" VERIFIER $1", []byte(verifier))
}

// SetManagesUsers gives or takes away a user's right to manage users. The
// last user who manages users cannot lose it.
func (c *Client) SetManagesUsers(ctx context.Context, name string, manages bool) error {
	if err := checkNames("ALTER USER", "user", name); err != nil {
		return err
	}
	statement := "ALTER USER " + name + " MANAGES USERS"
	if !manages {
		statement = "ALTER USER " + name + " NO MANAGES USERS"
	}
	return c.userStatement(ctx, statement, nil)
}

// SetRequiresChannelBinding sets whether a user logs in only with a login
// bound to its TLS connection ([Options.ChannelBinding]); an unbound login of
// such a user fails like a wrong password. It needs MANAGES USERS.
func (c *Client) SetRequiresChannelBinding(ctx context.Context, name string, require bool) error {
	if err := checkNames("ALTER USER", "user", name); err != nil {
		return err
	}
	statement := "ALTER USER " + name + " REQUIRE CHANNEL BINDING"
	if !require {
		statement = "ALTER USER " + name + " NO REQUIRE CHANNEL BINDING"
	}
	return c.userStatement(ctx, statement, nil)
}

// UserLimits are the limits of [Client.SetUserLimits]. A nil field keeps its
// limit; zero disables it.
type UserLimits struct {
	// MaxConnections bounds the user's logged-in connections. Lowering it
	// leaves open connections open and refuses new logins until fewer remain.
	MaxConnections *uint64
	// StatementsPerSec bounds the user's statements in a rolling second, at
	// most 65536; a statement over it fails with RATE_LIMITED.
	StatementsPerSec *uint64
}

// SetUserLimits sets the connection and statement limits of a user (ALTER
// USER ... LIMIT). It needs MANAGES USERS and at least one limit.
func (c *Client) SetUserLimits(ctx context.Context, name string, limits UserLimits) error {
	const command = "ALTER USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	var settings []string
	if limits.MaxConnections != nil {
		settings = append(settings, "max_connections = "+strconv.FormatUint(*limits.MaxConnections, 10))
	}
	if limits.StatementsPerSec != nil {
		settings = append(settings, "statements_per_sec = "+strconv.FormatUint(*limits.StatementsPerSec, 10))
	}
	if len(settings) == 0 {
		return requestErrorf(command, "LIMIT needs max_connections or statements_per_sec")
	}
	return c.userStatement(ctx, "ALTER USER "+name+" LIMIT "+strings.Join(settings, ", "), nil)
}

// DropUser drops a user. The last user who manages users cannot be dropped.
// With [IfExists] an absent user is not an error.
func (c *Client) DropUser(ctx context.Context, name string, guard ...Guard) error {
	if err := checkNames("DROP USER", "user", name); err != nil {
		return err
	}
	clause, err := guardClause("DROP USER", IfExists, guard)
	if err != nil {
		return err
	}
	return c.userStatement(ctx, "DROP USER"+clause+" "+name, nil)
}

// Grant gives user right on table: a table name, a prefix such as
// "tenant1_*" for every table whose name starts with it, [AllTables], or ""
// for the client's default table. A grant on a table goes when the table is
// dropped; prefix and [AllTables] grants stay. [RightMonitor], [RightBackup]
// and [RightReplication] are granted on [AllTables] only.
func (c *Client) Grant(ctx context.Context, right Right, table, user string) error {
	return c.GrantRights(ctx, table, user, right)
}

// Revoke takes away right on table (as for [Client.Grant]) from user, and the
// rights above it: after revoking [RightWrite], a user who had [RightAdmin]
// keeps [RightRead].
func (c *Client) Revoke(ctx context.Context, right Right, table, user string) error {
	return c.RevokeRights(ctx, table, user, right)
}

// GrantRights grants one or more rights in a single GRANT statement. The
// strongest table right in rights applies. Server rights need [AllTables].
func (c *Client) GrantRights(ctx context.Context, table, user string, rights ...Right) error {
	return c.rightStatement(ctx, "GRANT", rights, table, "TO", user)
}

// RevokeRights revokes one or more rights in a single REVOKE statement. The
// weakest table right in rights and every stronger table right are revoked.
func (c *Client) RevokeRights(ctx context.Context, table, user string, rights ...Right) error {
	return c.rightStatement(ctx, "REVOKE", rights, table, "FROM", user)
}

// Users lists the users and their rights (SHOW USERS). It needs MANAGES
// USERS.
func (c *Client) Users(ctx context.Context) ([]User, error) {
	const command = "SHOW USERS"
	reply, err := c.call(ctx, command, nil)
	if err != nil {
		return nil, err
	}
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "expected an array, got a reply of kind %d", reply.Kind)
	}
	users := make([]User, 0, len(reply.Array))
	for _, item := range reply.Array {
		user, err := parseUser(command, item)
		if err != nil {
			return nil, err
		}
		users = append(users, user)
	}
	return users, nil
}

// parseUser decodes one SHOW USERS map, which catalog user entries also carry.
func parseUser(command string, item Reply) (User, error) {
	if item.Kind != ReplyMap {
		return User{}, protocolErrorf(command, "expected a map per user, got a reply of kind %d", item.Kind)
	}
	name, _ := item.Lookup("name")
	manages, _ := item.Lookup("manages_users")
	grants, _ := item.Lookup("grants")
	if name.Kind != ReplyBulk || manages.Kind != ReplyBoolean || grants.Kind != ReplyMap {
		return User{}, protocolErrorf(command, "a user needs name, manages_users and grants")
	}
	user := User{Name: string(name.Bulk), ManagesUsers: manages.Bool, Grants: make(map[string]Right, len(grants.Map))}
	if requires, ok := item.Lookup("requires_channel_binding"); ok {
		if requires.Kind != ReplyBoolean {
			return User{}, protocolErrorf(command, "requires_channel_binding of user %s is not a boolean", user.Name)
		}
		user.RequiresChannelBinding = requires.Bool
	}
	for _, grant := range grants.Map {
		if grant.Key.Kind != ReplyBulk || grant.Value.Kind != ReplyBulk {
			return User{}, protocolErrorf(command, "the grants of user %s are not table names and rights", user.Name)
		}
		user.Grants[string(grant.Key.Bulk)] = Right(grant.Value.Bulk)
	}
	if rights, ok := item.Lookup("server_rights"); ok {
		if rights.Kind != ReplyArray {
			return User{}, protocolErrorf(command, "server_rights of user %s is not a list", user.Name)
		}
		for _, right := range rights.Array {
			if right.Kind != ReplyBulk {
				return User{}, protocolErrorf(command, "server_rights of user %s holds a non-text right", user.Name)
			}
			user.ServerRights = append(user.ServerRights, Right(right.Bulk))
		}
	}
	if verifiers, ok := item.Lookup("verifiers"); ok {
		n, valid := verifiers.Uint64()
		if !valid || n < 1 || n > 2 {
			return User{}, protocolErrorf(command, "verifiers of user %s is not 1 or 2", user.Name)
		}
		user.Verifiers = int(n)
	}
	return user, nil
}

func (c *Client) rightStatement(ctx context.Context, verb string, rights []Right, table, preposition, user string) error {
	if len(rights) == 0 {
		return requestErrorf(verb, "at least one right is required")
	}
	var list strings.Builder
	for i, right := range rights {
		switch right {
		case RightRead, RightWrite, RightAdmin:
		case RightMonitor, RightBackup, RightReplication:
			if table != AllTables {
				return requestErrorf(verb, "%s is a server right, granted on * only", right)
			}
		default:
			return requestErrorf(verb, "unknown right %q: rights are READ, WRITE, ADMIN, MONITOR, BACKUP and REPLICATION", right)
		}
		if i > 0 {
			list.WriteString(", ")
		}
		list.WriteString(string(right))
	}
	if prefix, ok := strings.CutSuffix(table, "*"); ok && prefix != "" {
		if err := checkNames(verb, "table prefix", prefix); err != nil {
			return err
		}
	} else if table != AllTables {
		var err error
		if table, err = c.tableName(verb, table); err != nil {
			return err
		}
	}
	if err := checkNames(verb, "user", user); err != nil {
		return err
	}
	return c.userStatement(ctx, verb+" "+list.String()+" ON "+table+" "+preposition+" "+user, nil)
}

// userStatement sends a user or right statement, which answers +OK.
func (c *Client) userStatement(ctx context.Context, statement string, param []byte) error {
	var params [][]byte
	if param != nil {
		params = [][]byte{param}
	}
	reply, err := c.call(ctx, statement, params)
	if err != nil {
		return err
	}
	return expectSimple(reply, commandOf(statement), "OK")
}

// The bounds of a verifier's salt and iteration count the server accepts.
const (
	minVerifierSaltBytes  = 16
	maxVerifierSaltBytes  = 256
	maxVerifierIterations = 1000000
)

// ComputeVerifierWithSalt computes the SCRAM-SHA-256 verifier of password with
// a given salt and iteration count, as [ComputeVerifier] does with a random
// salt. [Client.AddVerifier] needs a verifier with the salt and iterations of
// the user's current one: a login as the user receives them as s= and i= in
// the SCRAM server-first message, and [ParseVerifier] reads them from a
// verifier.
func ComputeVerifierWithSalt(password string, salt []byte, iterations int) (string, error) {
	if password == "" {
		return "", requestErrorf("", "empty password; a user logs in with a password")
	}
	if len(salt) < minVerifierSaltBytes || len(salt) > maxVerifierSaltBytes {
		return "", requestErrorf("", "a verifier salt has %d to %d bytes, got %d", minVerifierSaltBytes, maxVerifierSaltBytes, len(salt))
	}
	if iterations < DefaultVerifierIterations || iterations > maxVerifierIterations {
		return "", requestErrorf("", "a verifier needs %d to %d iterations, got %d", DefaultVerifierIterations, maxVerifierIterations, iterations)
	}
	return formatVerifier(password, salt, iterations)
}

// ParseVerifier reads the salt and iteration count of a verifier
// SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>.
func ParseVerifier(verifier string) (salt []byte, iterations int, err error) {
	bad := func() ([]byte, int, error) {
		return nil, 0, requestErrorf("", "not a SCRAM-SHA-256 verifier")
	}
	rest, ok := strings.CutPrefix(verifier, "SCRAM-SHA-256$")
	if !ok {
		return bad()
	}
	parameters, keys, ok := strings.Cut(rest, "$")
	if !ok || !strings.Contains(keys, ":") {
		return bad()
	}
	iterationsText, saltText, ok := strings.Cut(parameters, ":")
	if !ok {
		return bad()
	}
	iterations, err = strconv.Atoi(iterationsText)
	if err != nil || iterations < DefaultVerifierIterations || iterations > maxVerifierIterations {
		return bad()
	}
	salt, err = base64.StdEncoding.DecodeString(saltText)
	if err != nil || len(salt) < minVerifierSaltBytes || len(salt) > maxVerifierSaltBytes {
		return bad()
	}
	return salt, iterations, nil
}

// AddVerifier gives user a second verifier (ALTER USER ... ADD VERIFIER), so
// both the old and the new password log in while clients move to the new
// one; then run [Client.DropOldVerifier]. The verifier must use the salt and
// iterations of the user's current one ([ComputeVerifierWithSalt]). A user
// may do this for themselves; another user needs MANAGES USERS.
func (c *Client) AddVerifier(ctx context.Context, user, verifier string) error {
	const command = "ALTER USER"
	if err := checkNames(command, "user", user); err != nil {
		return err
	}
	if _, _, err := ParseVerifier(verifier); err != nil {
		return annotate(command, err)
	}
	return c.userStatement(ctx, "ALTER USER "+user+" ADD VERIFIER $1", []byte(verifier))
}

// RotatePassword gives the user this client logs in as a second password
// (ALTER USER ... ADD VERIFIER). It computes the verifier with the salt and
// iterations its login received, so no verifier text is needed, and logs in
// with newPassword from then on. Both passwords log in until
// [Client.DropOldVerifier]: move every other client, pool and watch to the
// new password first. A client without a user is refused, and so is a user
// that already has two verifiers.
func (c *Client) RotatePassword(ctx context.Context, newPassword string) error {
	const command = "ALTER USER"
	user := c.opts.uri.User
	if user == "" {
		return requestErrorf(command, "RotatePassword needs a client that logs in as a user")
	}
	if newPassword == "" {
		return requestErrorf(command, "empty password; a user logs in with a password")
	}
	cn, err := c.connection(ctx)
	if err != nil {
		return err
	}
	if len(c.opts.addresses) != 0 {
		ctx = context.WithValue(ctx, connectionContextKey{}, cn)
	}
	verifier, err := ComputeVerifierWithSalt(newPassword, cn.loginSalt, cn.loginIterations)
	if err != nil {
		return annotate(command, err)
	}
	if err := c.userStatement(ctx, "ALTER USER "+user+" ADD VERIFIER $1", []byte(verifier)); err != nil {
		return err
	}
	c.loginMu.Lock()
	c.opts.uri.Password = newPassword
	c.loginMu.Unlock()
	return nil
}

// DropOldVerifier removes the older of user's two verifiers (ALTER USER ...
// DROP OLD VERIFIER), so only the password of the added one logs in. On a
// user with one verifier it changes nothing.
func (c *Client) DropOldVerifier(ctx context.Context, user string) error {
	if err := checkNames("ALTER USER", "user", user); err != nil {
		return err
	}
	return c.userStatement(ctx, "ALTER USER "+user+" DROP OLD VERIFIER", nil)
}

// AddVerifier runs [Client.AddVerifier] on a leased client.
func (p *Pool) AddVerifier(ctx context.Context, user, verifier string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.AddVerifier(ctx, user, verifier)
	})
	return err
}

// DropOldVerifier runs [Client.DropOldVerifier] on a leased client.
func (p *Pool) DropOldVerifier(ctx context.Context, user string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.DropOldVerifier(ctx, user)
	})
	return err
}
