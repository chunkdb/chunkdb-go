// Package chunkdb connects Go applications to chunkdb, a storage engine for typed grid data.
// A block holds column values at a grid coordinate.
// A chunk groups a fixed rectangle of blocks; an area selects a rectangle of chunks.
// A schema defines each table's columns and chunk dimensions.
//
// # First connection
//
// Start a server, then connect with its administrator URI:
//
//	client, err := chunkdb.ConnectURI(ctx, uri)
//	if err != nil { return err }
//	defer client.Close()
//
// A fresh server has no tables.
// Run v2/examples/world in the repository to create a table, write blocks, read an area, and watch a change.
// [Client.CreateTable] creates tables directly; [Client.Migrate] provides repeatable named schema steps.
// An empty table argument uses [Options.Table] or the URI path.
// Without either selection, pass a table name explicitly; [DefaultTableName] is only a conventional name.
//
// # Values and versions
//
// [EncodeValue] lists the Go values for each column type.
// A nil record means an absent block; a nil field means NULL.
// A chunk version identifies state for conditional writes; use [IfVersion] to compare it for equality.
// A revision orders committed changes within a table's change feed.
//
// # Connections and transactions
//
// [Client] supports concurrent use. [Pool] leases several connections.
// Set [Options.Group] to discover a managed replication group from seed addresses.
// Credentials use SCRAM-SHA-256; chunks:// enables TLS.
// Over TLS each login is bound to its connection, so a login relayed by something that ends TLS fails; set [Options.ChannelBinding] to [ChannelBindingOff] behind a load balancer that ends TLS.
// Network methods take a context; an interrupted in-flight request closes its connection.
// After a lost reply the next ordinary request reconnects without replaying the failed request.
// Managed clients can retry a statement once after a definitive leadership refusal.
// Set [Options.ReadOwnWrites] to see your own writes on every member of a group; [AfterPosition] and [AfterLatest] require a state for single reads.
//
// [Client.Transaction] reads several tables at one snapshot and publishes writes to one table together.
// Conflict retries can repeat its callback; keep external effects outside it.
// [Client.FlushWAL] makes previously acknowledged writes durable.
// [Client.CreateUser] and [Client.Grant] manage users and table access.
//
// # Watches and server operations
//
// [Client.Watch] uses a separate connection; close each watch yourself.
// [Client.CreateSlot] and [Watch.Ack] support durable consumers.
// [Client.Migrate] applies independently durable named steps and skips unchanged completed steps.
// [Client.Do] sends other CQL statements; backup paths refer to the server's filesystem.
//
// Errors support errors.Is and errors.As; see [Error] and [MigrationError].
package chunkdb

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"maps"
	"math"
	"net"
	neturl "net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/chunkdb/chunkdb-go/v2/internal/endpoint"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/scram"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// URI is a parsed chunk:// or chunks:// endpoint.
type URI struct {
	Scheme string
	Secure bool
	Host   string
	Port   int
	// User and Password are the login, percent-decoded. An empty User logs
	// in without a user, which only a server started with --auth none
	// accepts.
	User     string
	Password string
	Path     string

	// Keep URI comparable for callers that compare resolved endpoints.
	otherAddresses string
}

// ParseURI parses a chunk:// or chunks:// target, for example
// chunk://user:password@host:4242/table. Separate several addresses with
// commas. Each port defaults to [DefaultPort]. The user and password are
// taken from the userinfo component, where %XX escapes let them hold ':',
// '@' or '/'.
func ParseURI(raw string) (URI, error) {
	parsed, err := endpoint.Parse(raw)
	if err != nil {
		return URI{}, newError(KindConnection, PhaseConnect, "", err.Error(), nil)
	}
	return URI{
		Scheme:         parsed.Scheme,
		Secure:         parsed.Secure,
		Host:           parsed.Host,
		Port:           parsed.Port,
		User:           parsed.User,
		Password:       parsed.Password,
		Path:           parsed.Path,
		otherAddresses: parsed.OtherAddresses,
	}, nil
}

// String formats the URI. The user and password, when present, are
// percent-encoded into the userinfo component.
func (u URI) String() string {
	scheme := u.Scheme
	if u.Secure {
		scheme = "chunks"
	}
	if scheme == "" {
		scheme = "chunk"
	}

	auth := ""
	switch {
	case u.Password != "":
		auth = neturl.UserPassword(u.User, u.Password).String() + "@"
	case u.User != "":
		auth = neturl.User(u.User).String() + "@"
	}

	address := u.Address()
	if u.otherAddresses != "" {
		address += "," + u.otherAddresses
		address = strings.ReplaceAll(address, "%", "%25")
	}

	path := u.Path
	if path == "" {
		path = "/"
	}

	return scheme + "://" + auth + address + path
}

// Table reports the table the path names: "terrain" for /terrain, empty for
// / (no table is selected). A path with more than one
// segment is an error.
func (u URI) Table() (string, error) {
	return TableFromPath(u.Path)
}

// TableFromPath is [URI.Table] for a bare path.
func TableFromPath(path string) (string, error) {
	name := strings.TrimPrefix(path, "/")
	if strings.Contains(name, "/") {
		return "", connectionErrorf("", nil, "the chunk URI path must name one table")
	}
	return name, nil
}

// Address returns the first configured host:port dial target.
func (u URI) Address() string {
	return net.JoinHostPort(u.Host, strconv.Itoa(u.Port))
}

// Addresses returns the configured host:port targets in discovery order.
func (u URI) Addresses() []string {
	if u.otherAddresses == "" {
		return []string{u.Address()}
	}
	return append([]string{u.Address()}, strings.Split(u.otherAddresses, ",")...)
}

// setAddresses takes normalized, nonempty host:port targets.
func (u *URI) setAddresses(addresses []string) {
	host, port, _ := net.SplitHostPort(addresses[0])
	u.Host = host
	u.Port, _ = strconv.Atoi(port)
	u.otherAddresses = strings.Join(addresses[1:], ",")
}

func normalizeAddresses(addresses []string) ([]string, error) {
	normalized, err := endpoint.NormalizeAddresses(addresses)
	if err != nil {
		return nil, newError(KindConnection, PhaseConnect, "", err.Error(), nil)
	}
	return normalized, nil
}

// DefaultTimeout is used for connect and command deadlines when [Options]
// leaves them at zero.
const DefaultTimeout = 5 * time.Second

const (
	defaultHost = "127.0.0.1"
	// DefaultPort is the chunkdb server port used when a URI omits one.
	DefaultPort = endpoint.DefaultPort
	// DefaultTableName is a conventional table name retained for compatibility.
	// Clients never select it implicitly.
	DefaultTableName = "default"
)

// Options configure a [Client].
//
// Explicit fields win over values taken from URI. A zero Host, Port, User or
// Password falls back to URI and then to the package default.
type Options struct {
	// SessionOptions negotiates HELLO WITH keys. Unknown keys are reported as not applied.
	SessionOptions map[string]any

	// URI is a chunk:// or chunks:// target, optionally carrying the user
	// and password as its userinfo component
	// (chunk://user:password@host:4242/) and the default table as its path.
	// A comma-separated authority lists the endpoints of a failover group.
	URI string

	Host string
	Port int
	// Addresses overrides the URI's endpoints with an ordered list of
	// host[:port] or [IPv6][:port] targets. It cannot be combined with Host
	// or Port. Several endpoints require a default table unless Group is set.
	Addresses []string
	// Group enables managed replication discovery from the configured
	// addresses. A nil Group keeps direct or table-primary routing.
	Group *GroupOptions
	// User and Password authenticate each connection with SCRAM-SHA-256.
	// The password never crosses the network.
	// Omitting User requires a server started with --auth none.
	User     string
	Password string
	// VerifierIterations is the PBKDF2 iteration count of the verifiers
	// [Client.CreateUser] and [Client.SetPassword] compute. Zero means
	// [DefaultVerifierIterations]; fewer are refused.
	VerifierIterations int

	// ConnectTimeout bounds establishing the socket and the TLS handshake.
	// Zero means [DefaultTimeout]; a negative value disables the
	// client-side deadline and leaves cancellation to the caller's context.
	ConnectTimeout time.Duration
	// CommandTimeout bounds sending one request and waiting for its reply.
	// Zero means [DefaultTimeout]; a negative value disables the client-side
	// deadline.
	CommandTimeout time.Duration

	// TLS forces a TLS transport. A chunks:// URI enables it as well.
	TLS bool
	// TLSInsecure skips certificate verification. Local testing only.
	TLSInsecure bool
	// TLSServerName overrides the SNI and hostname-verification target.
	TLSServerName string
	// CA, Cert, and Key hold PEM material for custom trust roots and client
	// certificates.
	CA   []byte
	Cert []byte
	Key  []byte
	// ChannelBinding binds each login made over TLS to its connection, so a
	// login relayed by something that ends TLS fails. Empty means
	// [ChannelBindingAuto]; use [ChannelBindingOff] when TLS ends at a load
	// balancer in front of the server, and [ChannelBindingRequire] to refuse
	// connections whose login cannot be bound.
	ChannelBinding ChannelBinding

	// PipelineDepth caps concurrent in-flight requests on one connection.
	// Zero and one both mean sequential request/reply.
	PipelineDepth int

	// SingleConnection keeps the client on the first connection that it opens.
	// Once that connection has ended, every later call fails with [ErrNotSent].
	// So whatever you checked after [Connect], for example the member and the
	// term in [ServerInfo.ReplicationGroup], holds for every statement. A
	// request that was sent and lost its reply has [RetryUnknownOutcome] as on
	// any other client. The option needs a single address and excludes Group,
	// [Pool] and [WithIDRetries]. Watch, SubscribeArea, BackupStream and
	// OpenReplicationPeer still open connections of their own.
	SingleConnection bool

	// ReadOwnWrites makes every read and transaction of the client see all
	// writes that it has confirmed before, on any member of a replication group
	// and after a change of the leader. The client keeps the highest position
	// of its replies and requires it for each read. A pool keeps one position
	// for all its clients. A server without read_positions is refused.
	ReadOwnWrites bool
	// PositionWait bounds how long a member can wait for the position that a
	// read requires, or for the quorum that [AfterLatest] asks. Zero means one
	// second, but at most half of CommandTimeout. It must be below
	// CommandTimeout. With a negative value the member does not wait.
	PositionWait time.Duration

	// Table is the client's default table: the one a method uses when its
	// table argument is "". Empty means the URI path
	// (chunk://host:4242/terrain). Without either, table methods require
	// an explicit table argument. Every statement
	// names its table on the wire.
	Table string
}

// ServerInfo holds server details and limits established when a connection opens.
type ServerInfo struct {
	// Address is the host:port used for this connection.
	Address      string
	ConnectionID uint64
	Features     []string
	// Options contains effective applied values; NotApplied maps other requested keys to reasons.
	Options       map[string]Reply
	NotApplied    map[string]string
	IdleTimeoutMS uint64
	Limits        ServerLimits
	// ReplicationRole is the server's local role at login: primary, follower,
	// mixed, or unknown. Empty means the server omitted replication metadata.
	ReplicationRole string
	// ReadOnly is the access mode reported alongside ReplicationRole.
	ReadOnly bool
	// ReplicationGroup is the group membership and election state at login.
	// It is nil on a standalone server. Use [Client.ShowReplicationGroup]
	// for the members and log positions.
	ReplicationGroup *ReplicationGroup
	// Cluster is the cluster of that group, or nil without one.
	Cluster *ClusterInfo

	// Protocol is the protocol version, always 3.
	Protocol      int
	ServerVersion string
	// MaxLineBytes bounds one statement line, CRLF included.
	MaxLineBytes int
	// MaxParameters is the most parameters one statement takes.
	MaxParameters int
	// MaxAreaChunks is the most chunks one [Client.GetArea] or
	// [Client.GetAreaAround] covers.
	MaxAreaChunks int
	// MaxResponseBytes caps the reply of one area read.
	MaxResponseBytes int
	// MaxScanLimit is the largest [Client.ScanChunks] limit.
	MaxScanLimit int
	// ServerSignature is the SCRAM server-final message (v=...) the client
	// checked when it logged in with a user; empty without a user.
	ServerSignature string
}

// protocolVersion is the chunkdb protocol this client speaks.
const protocolVersion = 3

type resolvedOptions struct {
	sessionOptions map[string]any

	uri            URI
	addresses      []string // Set for table-primary or managed group discovery.
	group          *groupState
	connectTimeout time.Duration
	commandTimeout time.Duration
	tls            bool
	tlsInsecure    bool
	tlsServerName  string
	ca             []byte
	cert           []byte
	key            []byte
	// channelBinding is never empty: "" resolves to ChannelBindingAuto.
	channelBinding ChannelBinding
	pipelineDepth  int
	single         bool
	positionWait   time.Duration
	table          string
	// verifierIterations is the PBKDF2 iteration count of new verifiers.
	verifierIterations int
}

// resolveTimeout maps the [Options] convention onto an internal duration where
// zero means "no client-side deadline".
func resolveTimeout(d time.Duration) time.Duration {
	switch {
	case d == 0:
		return DefaultTimeout
	case d < 0:
		return 0
	default:
		return d
	}
}

func resolveOptions(opts Options) (resolvedOptions, error) {
	var parsed URI
	if opts.URI != "" {
		var err error
		if parsed, err = ParseURI(opts.URI); err != nil {
			return resolvedOptions{}, err
		}
	}

	var addresses []string
	if opts.Addresses != nil || parsed.otherAddresses != "" {
		if opts.Host != "" || opts.Port != 0 {
			return resolvedOptions{}, connectionErrorf("", nil, "use an address list or Options.Host and Options.Port")
		}
		addresses = parsed.Addresses()
		if opts.Addresses != nil {
			var err error
			addresses, err = normalizeAddresses(opts.Addresses)
			if err != nil {
				return resolvedOptions{}, err
			}
			parsed.setAddresses(addresses)
		}
		if len(addresses) == 1 {
			addresses = nil
		}
	}
	if opts.SingleConnection && (opts.Group != nil || len(addresses) != 0) {
		return resolvedOptions{}, connectionErrorf("", nil, "SingleConnection needs a single address and no Group")
	}
	port := cmp.Or(opts.Port, parsed.Port, DefaultPort)
	if port <= 0 || port > 65535 {
		return resolvedOptions{}, connectionErrorf("", nil, "invalid port: %d", port)
	}

	user := cmp.Or(opts.User, parsed.User)
	password := cmp.Or(opts.Password, parsed.Password)
	secure := opts.TLS || parsed.Secure

	scheme := "chunk"
	if secure {
		scheme = "chunks"
	}

	if user == "" && password != "" {
		return resolvedOptions{}, connectionErrorf("", nil, "a password needs a user")
	}
	if user != "" && !isName(user) {
		return resolvedOptions{}, connectionErrorf("", nil, "invalid user name: names are [a-z_][a-z0-9_]*")
	}
	if user != "" && password == "" {
		return resolvedOptions{}, connectionErrorf("", nil, "the user has no password; put it in the URI, %s://USER:PASSWORD@host:4242/, or set Options.Password", scheme)
	}

	iterations := cmp.Or(opts.VerifierIterations, DefaultVerifierIterations)
	if iterations < DefaultVerifierIterations {
		return resolvedOptions{}, connectionErrorf("", nil, "VerifierIterations must be at least %d, got %d",
			DefaultVerifierIterations, iterations)
	}

	table := opts.Table
	if table == "" {
		var err error
		if table, err = TableFromPath(parsed.Path); err != nil {
			return resolvedOptions{}, err
		}
	}
	if table != "" && !isName(table) {
		return resolvedOptions{}, connectionErrorf("", nil, "invalid table name: names are [a-z_][a-z0-9_]*")
	}
	if opts.Group == nil && len(addresses) != 0 && table == "" {
		return resolvedOptions{}, connectionErrorf("", nil, "address discovery requires a table in Options.Table or the URI path")
	}

	channelBinding := cmp.Or(opts.ChannelBinding, ChannelBindingAuto)
	switch channelBinding {
	case ChannelBindingAuto, ChannelBindingOff:
	case ChannelBindingRequire:
		if !secure {
			return resolvedOptions{}, connectionErrorf("", nil, "ChannelBinding require needs TLS: use a chunks:// URI or Options.TLS")
		}
		if user == "" {
			return resolvedOptions{}, connectionErrorf("", nil, "ChannelBinding require needs a user: only a login with a user can be bound")
		}
	default:
		return resolvedOptions{}, connectionErrorf("", nil, "invalid ChannelBinding %q: use auto, off or require", opts.ChannelBinding)
	}

	session, err := sessionOptions(opts.SessionOptions)
	if err != nil {
		return resolvedOptions{}, err
	}
	if opts.ReadOwnWrites {
		if value, set := session[positionsOption]; set && value != true {
			return resolvedOptions{}, connectionErrorf("", nil, "ReadOwnWrites needs the session option positions")
		}
		session[positionsOption] = true
	}
	commandTimeout := resolveTimeout(opts.CommandTimeout)
	positionWait, err := resolvePositionWait(opts.PositionWait, commandTimeout)
	if err != nil {
		return resolvedOptions{}, err
	}
	resolved := resolvedOptions{
		sessionOptions: session,
		addresses:      addresses,
		uri: URI{
			Scheme:         scheme,
			Secure:         secure,
			Host:           cmp.Or(opts.Host, parsed.Host, defaultHost),
			Port:           port,
			User:           user,
			Password:       password,
			Path:           "/" + table,
			otherAddresses: parsed.otherAddresses,
		},
		connectTimeout:     resolveTimeout(opts.ConnectTimeout),
		commandTimeout:     commandTimeout,
		positionWait:       positionWait,
		tls:                secure,
		tlsInsecure:        opts.TLSInsecure,
		tlsServerName:      opts.TLSServerName,
		ca:                 opts.CA,
		cert:               opts.Cert,
		key:                opts.Key,
		channelBinding:     channelBinding,
		pipelineDepth:      max(1, opts.PipelineDepth),
		single:             opts.SingleConnection,
		table:              table,
		verifierIterations: iterations,
	}
	if opts.Group != nil {
		resolved.group, err = newGroupState(*opts.Group, resolved)
		if err != nil {
			return resolvedOptions{}, err
		}
		resolved.addresses = resolved.uri.Addresses()
	}
	return resolved, nil
}

// Client keeps a long-lived connection to a chunkdb server. Managed groups
// can use a second connection for reads with a separate preference.
//
// A Client is safe for concurrent use. By default it sends one request at a
// time; raise [Options.PipelineDepth] to keep several requests in flight on the
// same socket, whose replies come back in request order. The connection is
// established lazily and re-established on the next request after a transport
// failure. A request is never resent after a transport failure. Typed writes may
// refresh stale schema and retry as documented by [Client.SetBlock] and
// [Client.SetChunk].
//
// A client keeps the schemas of the tables it uses, to encode and decode
// values; see [Client.Schema].
type Client struct {
	pool *Pool // set once before a pooled client can be leased
	opts resolvedOptions
	// cluster finds the ranges of sharded tables. It is nil without
	// Options.Group and in a client for one group, which has a root.
	cluster *clusterState
	root    *Client
	slots   chan struct{}
	// dialGate serializes connection attempts so concurrent callers share one
	// dial instead of opening redundant sockets.
	dialGate chan struct{}
	// txGate lets one transaction at a time take every pipeline slot; see
	// [Client.holdConnection].
	txGate chan struct{}

	mu     sync.Mutex
	active *conn
	reader *conn // separate managed read route
	lease  *conn // pinned socket that is never redialed
	// peers has the clients for the other groups of the cluster, by group ID.
	peers  map[string]*Client
	single *conn // the first connection under SingleConnection, also after its end
	closed bool

	// hello describes the most recently selected connection.
	helloMu sync.Mutex
	hello   *ServerInfo

	positions *positionState // shared by the clients of a pool

	// schemas caches DESCRIBE replies by table name.
	schemaOps     schemaGate
	schemaMu      sync.Mutex
	schemaConn    *conn // scopes the cache to the selected multi-address connection
	schemas       map[string]*Schema
	schemaFetches map[string]schemaFetchState

	// loginMu guards opts.uri.Password, which RotatePassword replaces.
	loginMu sync.Mutex
}

// NewClient builds a client without connecting. The connection is opened on
// the first request, or explicitly by [Client.Connect].
func NewClient(opts Options) (*Client, error) {
	resolved, err := resolveOptions(opts)
	if err != nil {
		return nil, err
	}
	client := &Client{
		opts:      resolved,
		positions: &positionState{carry: opts.ReadOwnWrites},
		slots:     make(chan struct{}, resolved.pipelineDepth),
		dialGate:  make(chan struct{}, 1),
		txGate:    make(chan struct{}, 1),
		schemas:   make(map[string]*Schema),
	}
	if resolved.group != nil {
		client.cluster = newClusterState(resolved.group)
	}
	return client, nil
}

// Connect builds a client and opens its connection using SCRAM-SHA-256 authentication.
// A wrong or missing user or password returns [ErrAuth].
// Failure to verify the server's authentication proof returns [ErrConnection].
// An unsupported server protocol returns [ErrProtocol].
func Connect(ctx context.Context, opts Options) (*Client, error) {
	client, err := NewClient(opts)
	if err != nil {
		return nil, err
	}
	if err := client.Connect(ctx); err != nil {
		return nil, err
	}
	return client, nil
}

// ConnectURI is shorthand for [Connect] with only [Options.URI] set. Use
// [Connect] directly to combine a URI with other options.
func ConnectURI(ctx context.Context, uri string) (*Client, error) {
	return Connect(ctx, Options{URI: uri})
}

// URI reports the configured endpoints, with the default table as its path when
// one was configured. Note that [URI.String] renders the user and password
// into the userinfo component.
func (c *Client) URI() URI {
	c.loginMu.Lock()
	defer c.loginMu.Unlock()
	return c.opts.uri
}

// DefaultTable reports the table a method uses when its table argument is "":
// [Options.Table], else the URI path. Empty means no table was selected.
func (c *Client) DefaultTable() string {
	return c.opts.table
}

// ServerInfo returns server details and limits from the most recently selected connection,
// or nil before the first successful connection. The result is a copy.
func (c *Client) ServerInfo() *ServerInfo {
	c.helloMu.Lock()
	defer c.helloMu.Unlock()
	if c.hello == nil {
		return nil
	}
	info := *c.hello
	if info.ReplicationGroup != nil {
		group := *info.ReplicationGroup
		info.ReplicationGroup = &group
	}
	if info.Cluster != nil {
		cluster := *info.Cluster
		cluster.Endpoints = slices.Clone(cluster.Endpoints)
		info.Cluster = &cluster
	}
	info.Features = slices.Clone(info.Features)
	info.Options = maps.Clone(info.Options)
	for key, value := range info.Options {
		info.Options[key] = cloneReply(value)
	}
	info.NotApplied = maps.Clone(info.NotApplied)
	return &info
}

// Connect opens the connection if it is not already established. With several
// addresses it discovers a serving primary for the configured table. For a
// managed group it opens the route selected by the read preference.
func (c *Client) Connect(ctx context.Context) error {
	_, err := c.connectionFor(ctx, true)
	return err
}

// Close releases the connection. In-flight requests fail. A closed client
// cannot be reused; further calls report [ErrClosed].
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	active, reader, peers := c.active, c.reader, c.peers
	c.active, c.reader, c.peers = nil, nil, nil
	c.mu.Unlock()

	var err error
	for _, peer := range peers {
		err = errors.Join(err, peer.Close())
	}
	if active != nil {
		err = errors.Join(err, active.shutdown(closedError("")))
	}
	if reader != nil {
		err = errors.Join(err, reader.shutdown(closedError("")))
	}
	return err
}

// acquireSlot reserves one pipeline slot for the duration of a public call.
func (c *Client) acquireSlot(ctx context.Context, command string) (func(), error) {
	select {
	case c.slots <- struct{}{}:
		return func() { <-c.slots }, nil
	case <-ctx.Done():
		return nil, timeoutErrorf(command, ctx.Err(), "%s", ctx.Err())
	}
}

// holdConnection gives the caller the connection to itself: it takes every
// pipeline slot, so no other request of the client is sent until release.
// Requests already in flight finish first; later ones wait. txGate admits one
// holder at a time, so two transactions never each take part of the slots
// and wait on each other.
func (c *Client) holdConnection(ctx context.Context, command string) (release func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, timeoutErrorf(command, err, "%s", err)
	}
	select {
	case c.txGate <- struct{}{}:
	case <-ctx.Done():
		return nil, timeoutErrorf(command, ctx.Err(), "%s", ctx.Err())
	}
	taken := 0
	release = func() {
		for range taken {
			<-c.slots
		}
		<-c.txGate
	}
	for taken < cap(c.slots) {
		select {
		case c.slots <- struct{}{}:
			taken++
		case <-ctx.Done():
			release()
			return nil, timeoutErrorf(command, ctx.Err(), "%s", ctx.Err())
		}
	}
	return release, nil
}

// connection returns the live connection, dialing when necessary.
func (c *Client) connection(ctx context.Context) (*conn, error) {
	return c.connectionFor(ctx, false)
}

// currentConnection returns the selected socket or nil if it needs discovery.
// A lease never redials under the callback, even after a failed statement.
func (c *Client) currentConnection(target **conn) (*conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, closedError("")
	}
	if c.lease != nil {
		if err := c.lease.terminalError(); err != nil {
			return nil, err
		}
		if g := c.opts.group; g != nil && !g.current(c.lease) {
			return nil, connectionErrorf("CONNECT", nil, "the leased group session is stale")
		}
		return c.lease, nil
	}
	if c.single != nil {
		if err := c.single.terminalError(); err != nil {
			return nil, notSentError("", err)
		}
		return c.single, nil
	}
	cn := *target
	if cn == nil || cn.terminalError() != nil {
		return nil, nil
	}
	if g := c.opts.group; g != nil {
		if !g.current(cn) {
			return nil, nil
		}
		c.helloMu.Lock()
		c.hello = cn.info
		c.helloMu.Unlock()
	}
	return cn, nil
}

func (c *Client) connectionFor(ctx context.Context, read bool) (*conn, error) {
	if pinned := schemaConnection(ctx, c); pinned != nil {
		// roundTrip checks retirement under its queue lock before sending.
		return pinned, nil
	}
	target, other := &c.active, &c.reader
	preference := ReadLeader
	if read && c.opts.group != nil {
		preference = c.readRoute(ctx)
		if preference != ReadLeader {
			target, other = other, target
		}
	}
	if cn, err := c.currentConnection(target); cn != nil || err != nil {
		return cn, err
	}

	select {
	case c.dialGate <- struct{}{}:
	case <-ctx.Done():
		return nil, timeoutErrorf("CONNECT", ctx.Err(), "%s", ctx.Err())
	}
	defer func() { <-c.dialGate }()

	// Another caller may have connected while this one waited for the gate.
	if cn, err := c.currentConnection(target); cn != nil || err != nil {
		return cn, err
	}
	if c.opts.group != nil {
		c.mu.Lock()
		old := *target
		// A pooled client keeps only one idle route between leases.
		if (c.pool != nil || c.root != nil && c.root.pool != nil) && *other != nil {
			old = *other
		}
		c.mu.Unlock()
		if old != nil {
			_ = old.shutdown(closedError("CONNECT"))
		}
	}

	established, err := c.dial(ctx, false, preference)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = established.shutdown(closedError(""))
		return nil, closedError("")
	}
	// The connection can die between dialing and publishing it. shutdown marks
	// the connection failed before it detaches under this same lock, so
	// checking here is what keeps a dead connection from being published with
	// nothing left to clear it.
	if err := established.terminalError(); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	if len(c.opts.addresses) != 0 {
		c.resetSchemas(established)
	}
	c.helloMu.Lock()
	c.hello = established.info
	c.helloMu.Unlock()
	if c.cluster != nil {
		c.cluster.greet(established.info)
	}
	*target = established
	if c.opts.single {
		c.single = established
	}
	c.mu.Unlock()
	return established, nil
}

func (c *Client) dial(ctx context.Context, backupStream bool, preference ReadPreference) (*conn, error) {
	if c.opts.group != nil {
		return c.discoverGroup(ctx, backupStream, preference)
	}
	if len(c.opts.addresses) != 0 {
		return c.discoverPrimary(ctx, backupStream)
	}
	return c.dialAddress(ctx, backupStream, c.opts.uri.Address())
}

func (c *Client) dialAddress(ctx context.Context, backupStream bool, address string) (*conn, error) {
	dialCtx := ctx
	if c.opts.connectTimeout > 0 {
		var cancel context.CancelFunc
		dialCtx, cancel = context.WithTimeout(ctx, c.opts.connectTimeout)
		defer cancel()
	}

	dialer := &net.Dialer{}

	var (
		netConn net.Conn
		err     error
	)
	if c.opts.tls {
		var tlsConfig *tls.Config
		if tlsConfig, err = c.tlsConfig(); err != nil {
			return nil, err
		}
		netConn, err = (&tls.Dialer{NetDialer: dialer, Config: tlsConfig}).DialContext(dialCtx, "tcp", address)
	} else {
		netConn, err = dialer.DialContext(dialCtx, "tcp", address)
	}
	if err != nil {
		return nil, c.wrapDialError(ctx, dialCtx, address, err)
	}

	established := &conn{
		client:       c,
		address:      address,
		netConn:      netConn,
		reader:       bufio.NewReader(netConn),
		writer:       bufio.NewWriter(netConn),
		writeTurn:    make(chan struct{}, 1),
		backupStream: backupStream,
	}
	// A failed handshake closes the socket: the caller never gets the
	// connection, so nothing else would.
	if err := c.helloOn(ctx, established); err != nil {
		_ = established.shutdown(err)
		var typed *Error
		if !c.opts.tls && errors.Is(err, ErrConnection) && errors.As(err, &typed) && typed.Phase != PhaseAuth {
			hinted := *typed
			hinted.Message += "; check the URI scheme: chunk:// needs a plain listener, chunks:// needs TLS"
			hinted.Err = err
			return nil, &hinted
		}
		return nil, err
	}
	return established, nil
}

// helloOn performs the HELLO 3 handshake on a connection that has not been
// published yet, so it bypasses the pipeline slots held by the request that
// triggered the dial.
func (c *Client) helloOn(ctx context.Context, established *conn) error {
	var (
		reply  Reply
		answer scram.Final
		err    error
	)
	if c.opts.uri.User == "" {
		statement, params := helloOptions("HELLO 3", nil, c.opts.sessionOptions)
		reply, err = c.execOn(ctx, established, "HELLO", statement, params)
		err = c.helloError(err)
	} else {
		reply, answer, err = c.login(ctx, established)
	}
	if err != nil {
		return err
	}
	info, err := parseServerInfo(reply)
	if err != nil {
		return err
	}
	if err := c.checkPositions(info); err != nil {
		return err
	}
	info.Address = established.address
	if c.opts.uri.User != "" {
		if !hmac.Equal([]byte(info.ServerSignature), []byte(answer.ServerSignature)) {
			return newError(KindConnection, PhaseAuth, "HELLO",
				"the server could not prove it knows the password: its SCRAM signature does not match", nil)
		}
		established.loginSalt, established.loginIterations = answer.Salt, answer.Iterations
	}
	established.info = info
	return nil
}

// helloError reports a server of an older protocol as such, judged by the
// code and keys alone. A server of protocol 2 answers PROTOCOL without a
// reason key; a 1.x server does not know HELLO, or, when it requires a token,
// answers AUTH_REQUIRED although HELLO named a user, with no reason key.
// Keyed errors, such as AUTH_REQUIRED reason=channel_binding, retain the
// server's error. An older-protocol diagnostic returns ErrProtocol.
func (c *Client) helloError(err error) error {
	var typed *Error
	if !errors.As(err, &typed) {
		return err
	}
	_, hasReason := typed.ServerKeys["reason"]
	if (typed.ServerCode == CodeProtocol && !hasReason) ||
		typed.ServerCode == "UNKNOWN_COMMAND" || (typed.ServerCode == CodeAuthRequired && c.opts.uri.User != "" && !hasReason) {
		return protocolErrorf("HELLO",
			"the server speaks an older chunkdb protocol (it replied %q); this client needs a server of protocol 3",
			typed.ServerCode+" "+typed.ServerMessage)
	}
	return err
}

func (c *Client) tlsConfig() (*tls.Config, error) {
	config := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: c.opts.tlsInsecure,
		// An empty ServerName makes crypto/tls verify against the dial host,
		// which is what an unset TLSServerName should mean.
		ServerName: c.opts.tlsServerName,
	}

	if len(c.opts.ca) > 0 {
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(c.opts.ca) {
			return nil, newError(KindTLS, PhaseTLS, "", "CA option contains no valid PEM certificate", nil)
		}
		config.RootCAs = roots
	}

	if len(c.opts.cert) > 0 || len(c.opts.key) > 0 {
		pair, err := tls.X509KeyPair(c.opts.cert, c.opts.key)
		if err != nil {
			return nil, newError(KindTLS, PhaseTLS, "", "invalid client certificate or key: "+err.Error(), err)
		}
		config.Certificates = []tls.Certificate{pair}
	}
	return config, nil
}

// wrapDialError classifies a failed dial. A deadline that came from
// ConnectTimeout is reported as a timeout, TLS handshake and certificate
// problems as [ErrTLS], and everything else as [ErrConnection].
func (c *Client) wrapDialError(parent, dialCtx context.Context, address string, err error) *Error {
	if dialCtx.Err() != nil && parent.Err() == nil {
		return timeoutErrorf("CONNECT", err, "connection timeout to %s after %s; check the server address, port and network, or increase ConnectTimeout", address, c.opts.connectTimeout)
	}
	if parent.Err() != nil {
		return timeoutErrorf("CONNECT", parent.Err(), "%s", parent.Err())
	}
	if isTLSError(err) {
		return newError(KindTLS, PhaseTLS, "CONNECT", "TLS connection to "+address+": "+err.Error()+"; use chunks:// only with a TLS listener and check the trusted CA and server hostname", err)
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return connectionErrorf("CONNECT", err, "connection refused at %s: %s; start the server and check its listen address and port", address, err)
	}
	return connectionErrorf("CONNECT", err, "connect %s: %s; check the server address, port and network", address, err)
}

func isTLSError(err error) bool {
	var (
		recordErr  tls.RecordHeaderError
		alertErr   tls.AlertError
		verifyErr  *tls.CertificateVerificationError
		hostErr    x509.HostnameError
		authErr    x509.UnknownAuthorityError
		invalidErr x509.CertificateInvalidError
	)
	return errors.As(err, &recordErr) ||
		errors.As(err, &alertErr) ||
		errors.As(err, &verifyErr) ||
		errors.As(err, &hostErr) ||
		errors.As(err, &authErr) ||
		errors.As(err, &invalidErr)
}

// detach clears the client's reference to a dead connection so the next
// request dials a fresh one.
func (c *Client) detach(dead *conn) {
	c.mu.Lock()
	if c.active == dead {
		c.active = nil
	}
	if c.reader == dead {
		c.reader = nil
	}
	c.mu.Unlock()
}

// callDeadline carries both the caller's context and the derived
// command-timeout context so an expired deadline can be attributed correctly.
type callDeadline struct {
	parent  context.Context
	ctx     context.Context
	command string
	timeout time.Duration
	cancel  context.CancelFunc
}

// ownDeadline marks a context whose owner counts the command timeout itself.
type ownDeadline struct{}

func (c *Client) commandDeadline(ctx context.Context, command string) callDeadline {
	deadline := callDeadline{parent: ctx, ctx: ctx, command: command, timeout: c.opts.commandTimeout, cancel: func() {}}
	if c.opts.commandTimeout > 0 && ctx.Value(ownDeadline{}) == nil {
		deadline.ctx, deadline.cancel = context.WithTimeout(ctx, c.opts.commandTimeout)
	}
	return deadline
}

func (d callDeadline) err() *Error {
	parentErr := d.parent.Err()
	if end, exists := d.parent.Deadline(); parentErr == nil && exists && !time.Now().Before(end) {
		parentErr = context.DeadlineExceeded
	}
	if parentErr != nil {
		return timeoutErrorf(d.command, parentErr, "%s", parentErr)
	}
	cause := d.ctx.Err()
	if cause == nil {
		cause = context.DeadlineExceeded
	}
	return timeoutErrorf(d.command, cause, "command timeout after %s; check server availability or increase CommandTimeout; a sent write may have an unknown outcome", d.timeout)
}

// exec runs one statement on the live connection. The caller must already
// hold a pipeline slot.
func (c *Client) exec(ctx context.Context, command, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error) {
	read := c.opts.group != nil && groupRead(command)
	run := func(ctx context.Context) (Reply, error) {
		established, err := c.connectionFor(ctx, read)
		if err != nil {
			return Reply{}, err
		}
		return c.execRead(ctx, established, command, statement, params, options...)
	}
	if read {
		return repeatRead(ctx, c, run)
	}
	if c.opts.group != nil && schemaConnection(ctx, c) == nil {
		if routing.LeavesLeader(statement) {
			return c.leaveLeader(ctx, func(cn *conn) (Reply, error) {
				return c.execRead(ctx, cn, command, statement, params, options...)
			})
		}
		return c.followLeader(ctx, func() (Reply, error) { return run(ctx) })
	}
	return run(ctx)
}

// execRead runs a statement behind the position that ctx or the client
// requires. Writes and statements of a transaction require none.
func (c *Client) execRead(ctx context.Context, established *conn, command, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error) {
	prefix, latest, err := c.afterPrefix(ctx, established, command)
	if err != nil {
		return Reply{}, err
	}
	if err := checkLimits(established.info, command, prefix+statement, params); err != nil {
		return Reply{}, err
	}
	mark := c.positions.mark()
	reply, err := c.execAfter(ctx, established, prefix, command, statement, params, options...)
	if err == nil && latest {
		c.positions.settle(mark)
	}
	return reply, err
}

// checkLimits refuses a statement the server's HELLO limits do not admit.
func checkLimits(info *ServerInfo, command, statement string, params [][]byte) error {
	if info == nil {
		return nil
	}
	if len(statement)+2 > info.MaxLineBytes {
		return requestErrorf(command, "the statement takes %d bytes; the server takes lines of at most %d",
			len(statement)+2, info.MaxLineBytes)
	}
	if len(params) > info.MaxParameters {
		return requestErrorf(command, "%d parameters; the server takes at most %d", len(params), info.MaxParameters)
	}
	return nil
}

func (c *Client) execOn(ctx context.Context, established *conn, command, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error) {
	return c.execAfter(ctx, established, "", command, statement, params, options...)
}

func (c *Client) execAfter(ctx context.Context, established *conn, prefix, command, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error) {
	if command == "BACKUP" {
		fields := strings.Fields(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(statement), ";")))
		if len(fields) > 1 && strings.EqualFold(fields[1], "STREAM") {
			return Reply{}, requestErrorf(command, "use BackupStream for streaming replies")
		}
	}
	frame, err := wire.EncodeRequest(command, prefix+statement, params)
	if err != nil {
		return Reply{}, frameError(err)
	}
	var limits *wire.AreaReplyLimits
	var responseTarget **areaResponseControl
	if wire.IsAreaReadStatement(statement) {
		if len(options) == 0 {
			options = []areaReplyOptions{{AreaReplyOptions: wire.RawAreaReplyOptions(statement)}}
		}
		limits, err = limitsForArea(established.info, options)
		if err != nil {
			return Reply{}, err
		}
		responseTarget = options[0].response
	}

	deadline := c.commandDeadline(ctx, command)
	handedOff := false
	defer func() {
		if !handedOff {
			deadline.cancel()
		}
	}()

	write := mayApply(command, established.inTransaction.Load()) && !groupRead(command)
	mark := c.positions.mark()
	reply, err := established.roundTrip(deadline, frame, limits)
	if write && (outcomeUnknown(err) || (reply.Kind == ReplyError && reply.Code == CodeOutcomeUnknown)) {
		c.positions.lose()
	}
	if err != nil {
		return Reply{}, err
	}
	if write && reply.Kind != ReplyError {
		c.positions.settle(mark)
	}

	if reply.Kind == ReplyError {
		phase := PhaseResponse
		if (command == "HELLO" || command == "AUTH") && (reply.Code == CodeAuthFailed || reply.Code == CodeAuthRequired) {
			phase = PhaseAuth
		}
		return Reply{}, replyError(phase, command, reply)
	}
	if responseTarget != nil {
		*responseTarget = &areaResponseControl{connection: established, deadline: deadline}
		handedOff = true
	}
	return reply, nil
}

// pending is one request waiting for its reply.
type pending struct {
	command string
	ch      chan result
	limits  *wire.AreaReplyLimits
}

// commandOf reports KILL for every target. The queued request records the
// full command name only when the target is this connection.
const selfKillCommand = "KILL CONNECTION"

type result struct {
	reply    Reply
	position ReadPosition
	err      error
}

// conn is one established socket plus the goroutine reading its responses.
//
// The protocol has no request identifiers, so responses are matched to requests
// strictly in order: the queue is appended to while holding the write turn,
// together with the write itself, and drained in the same order by readLoop.
type conn struct {
	client          *Client
	address         string
	groupGeneration uint64 // assigned before a managed session is published
	netConn         net.Conn
	reader          *bufio.Reader
	writer          *bufio.Writer

	// writeTurn holds one token while a request is written. It is a channel
	// rather than a mutex so that a caller waiting behind a stalled write can
	// give up when its context ends.
	writeTurn chan struct{}

	// inTransaction is set while a transaction holds the connection between
	// BEGIN and COMMIT or ROLLBACK.
	inTransaction atomic.Bool

	mu            sync.Mutex
	queue         []*pending
	readerStarted bool
	failed        bool
	termErr       error
	watch         *watchSubscription
	watchStarted  bool
	// watchBlocked is set while the reader waits for the consumer of a watch.
	watchBlocked atomic.Bool

	// backupStream is immutable and marks a dedicated backup connection.
	backupStream bool

	// info is the HELLO reply; set before the connection is published.
	info            *ServerInfo
	loginSalt       []byte
	loginIterations int
}

// roundTrip writes one request and waits for its reply. A connection, TLS or
// timeout error after the write began reports an unknown outcome when the
// request may apply.
func (cn *conn) roundTrip(deadline callDeadline, wire []byte, limits ...*wire.AreaReplyLimits) (Reply, error) {
	written := func(err error) error { return err }
	if mayApply(deadline.command, cn.inTransaction.Load()) {
		written = func(err error) error { return unknownOutcome(err, deadline.command) }
	}
	waiter := &pending{command: deadline.command, ch: make(chan result, 1)}
	if deadline.command == "KILL" && cn.info != nil && cn.info.ConnectionID != 0 && killsConnection(wire, cn.info.ConnectionID) {
		waiter.command = selfKillCommand
	}
	if len(limits) != 0 {
		waiter.limits = limits[0]
	}

	if !cn.lockWrite(deadline.ctx) {
		return Reply{}, deadline.err()
	}
	cn.mu.Lock()
	if cn.failed {
		err := cn.termErr
		cn.mu.Unlock()
		cn.unlockWrite()
		// Detach defensively: a caller holding a reference to a connection that
		// died must not keep the client pinned to it.
		cn.client.detach(cn)
		if cn.client.opts.single && cn.info != nil {
			err = notSentError(deadline.command, err)
		}
		return Reply{}, err
	}
	if cn.groupGeneration != 0 && !cn.watchStarted && !cn.client.opts.group.current(cn) {
		cn.mu.Unlock()
		cn.unlockWrite()
		return Reply{}, connectionErrorf(deadline.command, nil, "the selected group session is stale")
	}
	cn.queue = append(cn.queue, waiter)
	if !cn.readerStarted {
		// A server can refuse the handshake before reading HELLO.
		cn.readerStarted = true
		go cn.readLoop()
	}
	cn.mu.Unlock()

	// A peer that stops reading blocks the write once the socket buffers are
	// full. The end of the call's context expires the write deadline, so the
	// write returns and the partly sent request drops the connection.
	interrupted := make(chan struct{})
	stop := context.AfterFunc(deadline.ctx, func() {
		_ = cn.netConn.SetWriteDeadline(time.Now())
		close(interrupted)
	})
	_, err := cn.writer.Write(wire)
	if err == nil {
		err = cn.writer.Flush()
	}
	if !stop() {
		<-interrupted
		_ = cn.netConn.SetWriteDeadline(time.Time{})
	}
	cn.unlockWrite()

	if err != nil {
		var wrapped error
		if deadline.ctx.Err() != nil {
			wrapped = deadline.err()
		} else {
			wrapped = newError(KindConnection, PhaseRequest, deadline.command, "write request: "+err.Error(), err)
		}
		res := cn.abandon(waiter, wrapped)
		cn.observe(res.position)
		return res.reply, written(res.err)
	}

	select {
	case res := <-waiter.ch:
		if res.err != nil {
			return Reply{}, written(res.err)
		}
		cn.observe(res.position)
		return res.reply, nil
	case <-deadline.ctx.Done():
		// The response for this request may still arrive, and without request
		// identifiers it cannot be skipped without desynchronizing every later
		// response. Dropping the connection is the only safe recovery.
		res := cn.abandon(waiter, deadline.err())
		cn.observe(res.position)
		return res.reply, written(res.err)
	}
}

// abandon returns an outcome the reader has committed, or retires the
// connection before a reply can be committed for the abandoned request.
func (cn *conn) abandon(waiter *pending, cause error) result {
	cn.mu.Lock()
	select {
	case res := <-waiter.ch:
		cn.mu.Unlock()
		return res
	default:
		cn.retireLocked(cause)
		cn.mu.Unlock()
		_ = cn.closeSocket()
		return result{err: cause}
	}
}

// lockWrite takes the write turn, or reports false when ctx ends while another
// request is being written. A free turn is always taken, so a request whose
// context already ended is still handled like any cancelled in-flight request;
// only a caller that gave up waiting has sent nothing and keeps the connection.
func (cn *conn) lockWrite(ctx context.Context) bool {
	select {
	case cn.writeTurn <- struct{}{}:
		return true
	default:
	}
	select {
	case cn.writeTurn <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (cn *conn) unlockWrite() { <-cn.writeTurn }

func (cn *conn) readLoop() {
	backupStream := cn.backupStream
	afterMemberRebalance := false
	for {
		// Wait for bytes before selecting the head: it is queued before its request is written.
		prefix, err := cn.reader.Peek(1)
		if err != nil {
			_ = cn.shutdown(cn.readError(err))
			return
		}
		cn.mu.Lock()
		var limits *wire.AreaReplyLimits
		startingBackup := false
		if len(cn.queue) != 0 {
			limits = cn.queue[0].limits
			startingBackup = backupStream && prefix[0] == '+' && cn.queue[0].command == backupStreamCommand
		}
		cn.mu.Unlock()
		if startingBackup {
			cn.handOffBackupStream()
			return
		}
		attribute, reply, err := wire.ReadMessage(cn.reader, limits)
		var position ReadPosition
		if err == nil && attribute != nil {
			position, err = positionOf(attribute)
		}
		if err != nil {
			_ = cn.shutdown(cn.readError(frameError(err)))
			return
		}

		cn.mu.Lock()
		watch := cn.watch
		streaming := cn.watchStarted
		var watchControl string
		if watch != nil && reply.Kind != ReplyPush && len(cn.queue) > 0 {
			watchControl = cn.queue[0].command
		}
		cn.mu.Unlock()
		if streaming {
			afterMemberRebalance = false
		}
		// A one-way ACK can cross the terminal push and reach the ordinary
		// statement handler. Its refusal must not consume a queued reply.
		if afterMemberRebalance && reply.Kind == ReplyError && reply.Code == CodeInvalidArgument &&
			reply.Message == "no slot watch is open" {
			continue
		}
		admissionRefusal := (reply.Code == CodeRateLimited && reply.Keys["reason"] == "statements_per_sec") ||
			(reply.Code == CodeBusy && reply.Keys["reason"] == "user_admission_memory")
		areaControl := watchControl == "WATCH AREA" && (reply.Code == CodeInvalidArgument || reply.Code == CodeRateLimited || admissionRefusal) &&
			!terminalReply("WATCH AREA", reply)
		unwatchRefused := watchControl == "UNWATCH" && admissionRefusal
		if reply.Kind == ReplyPush {
			if len(reply.Array) == 0 || reply.Array[0].Kind != ReplyBulk {
				_ = cn.shutdown(protocolErrorf("", "push has no string kind"))
				return
			}
			switch string(reply.Array[0].Bulk) {
			case "schema", "change", "progress", "resync", "chunks", "catalog":
			case "rebalance":
				if watch == nil || !watch.member {
					continue
				}
				if !cn.endRebalancedWatch(watch, reply) {
					return
				}
				afterMemberRebalance = true
				continue
			case "replication", "collect", "compact":
				if watch == nil || !watch.replication {
					continue
				}
			default:
				continue // Fully decoded unknown pushes consume no ordinary response.
			}
		}
		if watch == nil && reply.Kind == ReplyPush {
			_ = cn.shutdown(protocolErrorf("", "push outside a watch"))
			return
		}
		if watch != nil && (reply.Kind == ReplyPush || (reply.Kind == ReplyError && !areaControl && !unwatchRefused)) {
			if reply.Kind == ReplyError {
				// not_leader ends an open slot watch. No ACK is refused with it.
				moved := reply.Code == CodeInvalidArgument && reply.Keys["reason"] == ReasonNotLeader
				ackRefused := reply.Code == CodeInvalidArgument || admissionRefusal
				if !streaming || watch.slot == "" || !ackRefused || moved || terminalReply("WATCH", reply) {
					_ = cn.shutdown(replyError(PhaseResponse, "WATCH", reply))
					return
				}
			}
			if !cn.deliverPush(watch, reply) {
				return
			}
			continue
		}
		if !cn.deliverReply(reply, position) {
			return
		}
		// The reply goes into the stream too, after the pushes of the old areas.
		if watch != nil && watch.areaCuts && watchControl == "WATCH AREA" && reply.Kind == ReplyMap && !cn.deliverPush(watch, reply) {
			return
		}
	}
}

// deliverPush reports false when the subscription has ended.
func (cn *conn) deliverPush(watch *watchSubscription, reply Reply) bool {
	cn.watchBlocked.Store(true)
	defer cn.watchBlocked.Store(false)
	select {
	case watch.pushes <- reply:
	case <-watch.closing:
	case <-watch.done:
		return false
	}
	return true
}

func (cn *conn) endRebalancedWatch(watch *watchSubscription, reply Reply) bool {
	cn.mu.Lock()
	if cn.failed {
		cn.mu.Unlock()
		return false
	}
	watch.rebalanced.Store(true)
	cn.watch = nil
	cn.watchStarted = false
	cn.mu.Unlock()
	// Once detached, the reader alone owns this subscription's done channel.
	select {
	case watch.pushes <- reply:
	case <-watch.closing:
	}
	close(watch.done)
	return true
}

// readError converts a transport-level read failure into a client error.
func (cn *conn) readError(err error) error {
	var typed *Error
	if errors.As(err, &typed) {
		return typed
	}
	return connectionErrorf("", err, "connection closed: %s", err)
}

// terminalError reports the failure that tore the connection down, or nil while
// it is still usable.
func (cn *conn) terminalError() error {
	cn.mu.Lock()
	defer cn.mu.Unlock()
	if !cn.failed {
		return nil
	}
	return cn.termErr
}

// deliverReply commits the head reply and any known unexecuted outcomes
// under the same lock used by write failure and cancellation.
func (cn *conn) deliverReply(reply Reply, position ReadPosition) bool {
	cn.mu.Lock()
	if cn.failed {
		cn.mu.Unlock()
		return false
	}
	if len(cn.queue) == 0 {
		cn.retireLocked(protocolErrorf("", "unsolicited response from server"))
		cn.mu.Unlock()
		_ = cn.closeSocket()
		return false
	}
	waiter := cn.queue[0]
	cn.queue = cn.queue[1:]
	closes := terminalReply(waiter.command, reply)
	refused := reply.Kind == ReplyError && len(cn.client.opts.addresses) != 0 && followerRefusal(reply)
	if cn.client.opts.group != nil && reply.Kind == ReplyError &&
		((reply.Code == CodeInvalidArgument && groupRefusal(reply.Keys["reason"])) || reply.Code == CodeOutcomeUnknown) {
		refused = true
	}
	if refused {
		// Preserve this reply. Later in-flight requests keep
		// the normal lost-reply semantics when we retire the socket.
		cn.retireLocked(connectionErrorf("", nil, "the server can no longer confirm writes on this session"))
	} else if closes {
		cause := reply.Code
		if cause == "" {
			cause = waiter.command
		}
		cn.retireLocked(connectionErrorf("", errNotExecuted,
			"the server closed the connection after %s to an earlier request; this request was not executed", cause))
	} else if waiter.command == "WATCH" && reply.Kind == ReplyMap {
		cn.watchStarted = true
	}
	waiter.ch <- result{reply: reply, position: position}
	cn.mu.Unlock()
	if closes || refused {
		_ = cn.closeSocket()
	}
	return !closes && !refused
}

// shutdown tears the connection down exactly once: it records the cause,
// closes the socket, fails every queued request, and detaches the connection so
// the next request dials a fresh one.
//
// The teardown is synchronous on purpose. A request abandoned mid-flight must
// not leave a dead connection published for the next caller to write into,
// which it would if detaching were left to readLoop.
func (cn *conn) shutdown(cause error) error {
	cn.mu.Lock()
	if cn.failed {
		cn.mu.Unlock()
		return nil
	}
	cn.retireLocked(cause)
	cn.mu.Unlock()
	return cn.closeSocket()
}

// retireLocked marks the connection failed and publishes every queued
// outcome before releasing the lock. Each waiter owns a single buffered slot.
func (cn *conn) retireLocked(cause error) {
	cn.failed = true
	cn.termErr = cause
	if cn.groupGeneration != 0 && errors.Is(cause, ErrConnection) && !errors.Is(cause, ErrClosed) {
		cn.client.opts.group.invalidate(cn)
	}
	for _, waiter := range cn.queue {
		waiter.ch <- result{err: cause}
	}
	cn.queue = nil
	if cn.watch != nil {
		close(cn.watch.done)
	}
}

func (cn *conn) closeSocket() error {
	cn.client.detach(cn)
	closeErr := cn.netConn.Close()

	if errors.Is(closeErr, net.ErrClosed) {
		return nil
	}
	return closeErr
}

// parseServerInfo parses and checks a HELLO reply.
func parseServerInfo(reply Reply) (*ServerInfo, error) {
	if reply.Kind != ReplyMap {
		return nil, protocolErrorf("HELLO", "HELLO reply is not a map")
	}
	protocol, _ := reply.Lookup("protocol")
	if value, ok := protocol.Int64(); !ok || value != protocolVersion {
		return nil, protocolErrorf("HELLO", "the server replied with another protocol, expected %d", protocolVersion)
	}
	version, ok := reply.Lookup("server_version")
	if !ok || version.Kind != ReplyBulk {
		return nil, protocolErrorf("HELLO", "HELLO reply has no server_version")
	}
	info := &ServerInfo{Protocol: protocolVersion, ServerVersion: string(version.Bulk)}
	for _, field := range []struct {
		key    string
		target *int
	}{
		{"max_line_bytes", &info.MaxLineBytes},
		{"max_parameters", &info.MaxParameters},
		{"max_area_chunks", &info.MaxAreaChunks},
		{"max_response_bytes", &info.MaxResponseBytes},
		{"max_scan_limit", &info.MaxScanLimit},
	} {
		value, _ := reply.Lookup(field.key)
		number, ok := value.Int64()
		if !ok || number <= 0 || number > min(1<<40, math.MaxInt) {
			return nil, protocolErrorf("HELLO", "HELLO reply has no valid %s", field.key)
		}
		*field.target = int(number)
	}
	// A bulk string after a login with a user, null without one.
	if signature, ok := reply.Lookup("server_signature"); ok && signature.Kind == ReplyBulk {
		info.ServerSignature = string(signature.Bulk)
	}
	if err := parseHelloExtensions(reply, info); err != nil {
		return nil, err
	}
	return info, nil
}

// ConnectionInfo is one live connection visible to the requesting user.
// User and Statement are nil when the connection has no authenticated user or active statement.
type ConnectionInfo struct {
	ID        uint64
	User      *string
	Peer      string
	State     string
	Statement *string
	// Progress reports file and byte counts while RESTORE TABLE copies or
	// awaits publication, or while BACKUP STREAM sends the file inventory and
	// contents. CHECK TABLE reports its chunk counts in the file fields.
	// CREATE INDEX reports the chunk fields. Nil means no reported progress.
	Progress *RestoreProgress
}

// RestoreProgress reports the work of a connection's current statement.
type RestoreProgress struct {
	FilesDone, FilesTotal, BytesDone, BytesTotal uint64
	ChunksDone, ChunksTotal                      uint64
}

// ShowConnections lists connections owned by the current user incarnation.
// MONITOR or ADMIN on * permits listing other users' connections.
func (c *Client) ShowConnections(ctx context.Context) ([]ConnectionInfo, error) {
	reply, err := c.call(ctx, "SHOW CONNECTIONS", nil)
	if err != nil {
		return nil, err
	}
	return parseConnections(reply)
}

func parseConnections(reply Reply) ([]ConnectionInfo, error) {
	bad := func() error { return protocolErrorf("SHOW CONNECTIONS", "invalid connection listing") }
	if reply.Kind != ReplyArray {
		return nil, bad()
	}
	connections := make([]ConnectionInfo, 0, len(reply.Array))
	seen := make(map[uint64]struct{}, len(reply.Array))
	for _, item := range reply.Array {
		id, exists := item.Lookup("id")
		n, valid := id.Uint64()
		if item.Kind != ReplyMap || !exists || !valid || n == 0 {
			return nil, bad()
		}
		if _, duplicate := seen[n]; duplicate {
			return nil, bad()
		}
		seen[n] = struct{}{}
		connection := ConnectionInfo{ID: n}
		for _, field := range []struct {
			name   string
			target **string
		}{{"user", &connection.User}, {"statement", &connection.Statement}} {
			value, exists := item.Lookup(field.name)
			if !exists || (value.Kind != ReplyNull && (value.Kind != ReplyBulk || !utf8.Valid(value.Bulk))) {
				return nil, bad()
			}
			if value.Kind == ReplyBulk {
				text := string(value.Bulk)
				*field.target = &text
			}
		}
		for _, field := range []struct {
			name   string
			target *string
		}{{"peer", &connection.Peer}, {"state", &connection.State}} {
			value, exists := item.Lookup(field.name)
			if !exists || value.Kind != ReplyBulk || !utf8.Valid(value.Bulk) {
				return nil, bad()
			}
			*field.target = string(value.Bulk)
		}
		if progress, exists := item.Lookup("progress"); exists && progress.Kind != ReplyNull {
			if progress.Kind != ReplyMap {
				return nil, bad()
			}
			connection.Progress = &RestoreProgress{}
			for key, target := range map[string]*uint64{"files_done": &connection.Progress.FilesDone, "files_total": &connection.Progress.FilesTotal, "bytes_done": &connection.Progress.BytesDone, "bytes_total": &connection.Progress.BytesTotal} {
				value, exists := progress.Lookup(key)
				n, ok := value.Uint64()
				if !exists || !ok {
					return nil, bad()
				}
				*target = n
			}
			done, hasDone := progress.Lookup("chunks_done")
			total, hasTotal := progress.Lookup("chunks_total")
			if hasDone || hasTotal {
				count, ok := done.Uint64()
				limit, valid := total.Uint64()
				if !ok || !valid {
					return nil, bad()
				}
				connection.Progress.ChunksDone, connection.Progress.ChunksTotal = count, limit
			}
		}
		connections = append(connections, connection)
	}
	return connections, nil
}

// Cancel asks the server to cancel the target connection's current statement.
// False means no cancellable statement was found, including one past its decision boundary.
// Use a direct, single-address client for process-local connection IDs.
func (c *Client) Cancel(ctx context.Context, connectionID uint64) (bool, error) {
	return c.controlConnection(ctx, "CANCEL", "cancelled", connectionID)
}

// KillConnection closes the target connection after its current work is stopped safely.
// Killing the calling connection returns the acknowledgment before the socket closes.
// Use a direct, single-address client for process-local connection IDs.
func (c *Client) KillConnection(ctx context.Context, connectionID uint64) (bool, error) {
	return c.controlConnection(ctx, "KILL CONNECTION", "killed", connectionID)
}

// killsConnection recognizes the target of a framed KILL CONNECTION,
// including statements sent through Do.
func killsConnection(frame []byte, connectionID uint64) bool {
	line := strings.TrimSuffix(strings.TrimSpace(string(frame)), ";")
	words := strings.Fields(line)
	if len(words) != 3 || !strings.EqualFold(words[0], "KILL") || !strings.EqualFold(words[1], "CONNECTION") {
		return false
	}
	target, err := strconv.ParseUint(words[2], 10, 64)
	return err == nil && target == connectionID
}

func (c *Client) controlConnection(ctx context.Context, command, field string, id uint64) (bool, error) {
	if id == 0 {
		return false, requestErrorf(command, "connection ID must be positive")
	}
	reply, err := c.call(ctx, command+" "+strconv.FormatUint(id, 10), nil)
	if err != nil {
		return false, err
	}
	value, exists := reply.Lookup(field)
	if reply.Kind != ReplyMap || !exists || value.Kind != ReplyBoolean {
		return false, protocolErrorf(command, "invalid %s acknowledgment", field)
	}
	return value.Bool, nil
}

// ShowConnections lists live connections using a leased client.
func (p *Pool) ShowConnections(ctx context.Context) ([]ConnectionInfo, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]ConnectionInfo, error) { return c.ShowConnections(ctx) })
}

// Cancel cancels the target connection's active statement using a leased client.
func (p *Pool) Cancel(ctx context.Context, id uint64) (bool, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (bool, error) { return c.Cancel(ctx, id) })
}

// KillConnection closes the target connection using a leased client.
func (p *Pool) KillConnection(ctx context.Context, id uint64) (bool, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (bool, error) { return c.KillConnection(ctx, id) })
}

// ServerLimits reports negotiated ceilings without implying feature support.
type ServerLimits struct {
	MaxAreaChunks, MaxAreaResponseBytes              uint64
	TxnMaxWrittenChunks, TxnMaxReadChunks            uint64
	MaxWatches, MaxReturningRows, MaxExpressionNodes uint64
	MaxMessageBytes                                  uint64
	// RequestIDWindowMS and RequestIDMaxBytes bound how long the server knows
	// the result of a request with an ID. The oldest results leave first. Both
	// are zero on a server without request_ids.
	RequestIDWindowMS, RequestIDMaxBytes uint64
}

// Supports reports a protocol capability advertised by the server.
func (i *ServerInfo) Supports(feature string) bool {
	return i != nil && slices.Contains(i.Features, feature)
}

func sessionOptions(options map[string]any) (map[string]any, error) {
	normalized := make(map[string]any, len(options))
	for key, value := range options {
		name := strings.ToLower(key)
		if !isName(name) {
			return nil, requestErrorf("HELLO", "invalid option name %q", key)
		}
		if _, exists := normalized[name]; exists {
			return nil, requestErrorf("HELLO", "duplicate option %s", name)
		}
		switch name {
		case "client_name":
			text, ok := value.(string)
			if !ok || !utf8.ValidString(text) {
				return nil, requestErrorf("HELLO", "client_name requires UTF-8 text")
			}
		case "statement_timeout_ms":
			negative, magnitude, ok := integerOf(value)
			if !ok || negative || magnitude > 86400000 {
				return nil, requestErrorf("HELLO", "statement_timeout_ms requires milliseconds from 0 through 86400000")
			}
		case "default_tag":
			data, ok := value.([]byte)
			if !ok || len(data) > maxWriteTagBytes {
				return nil, requestErrorf("HELLO", "default_tag requires at most %d bytes", maxWriteTagBytes)
			}
		case positionsOption:
			if err := checkPositionsOption(value); err != nil {
				return nil, err
			}
		case "block_value_lookup":
			if _, ok := value.(bool); !ok {
				if data, ok := value.([]byte); !ok || len(data) != 1 || data[0] > 1 {
					return nil, requestErrorf("HELLO", "block_value_lookup requires a Boolean")
				}
			}
		}
		switch v := value.(type) {
		case []byte:
			normalized[name] = append([]byte{}, v...)
		case string:
			if !utf8.ValidString(v) {
				return nil, requestErrorf("HELLO", "option %s requires valid UTF-8", name)
			}
			normalized[name] = v
		case bool, nil:
			normalized[name] = v
		default:
			if _, _, ok := integerOf(value); !ok {
				return nil, requestErrorf("HELLO", "unsupported option value for %s", name)
			}
			normalized[name] = value
		}
	}
	return normalized, nil
}

func helloOptions(statement string, params [][]byte, options map[string]any) (string, [][]byte) {
	if len(options) == 0 {
		return statement, params
	}
	names := slices.Sorted(maps.Keys(options))
	assignments := make([]string, 0, len(names))
	for _, name := range names {
		var value string
		switch v := options[name].(type) {
		case string:
			params = append(params, []byte(v))
			value = "$" + strconv.Itoa(len(params))
		case []byte:
			params = append(params, v)
			value = "$" + strconv.Itoa(len(params))
		case bool:
			if v {
				value = "TRUE"
			} else {
				value = "FALSE"
			}
		case nil:
			value = "NULL"
		default:
			negative, magnitude, _ := integerOf(v)
			value = formatInteger(negative, magnitude)
		}
		assignments = append(assignments, name+" = "+value)
	}
	return statement + " WITH " + strings.Join(assignments, ", "), params
}

func parseHelloExtensions(reply Reply, info *ServerInfo) error {
	bad := func(key string) error { return protocolErrorf("HELLO", "invalid %s", key) }
	features, hasFeatures := reply.Lookup("features")
	if hasFeatures {
		if features.Kind != ReplyArray {
			return bad("features")
		}
		for _, feature := range features.Array {
			if feature.Kind != ReplyBulk || !utf8.Valid(feature.Bulk) {
				return bad("features")
			}
			info.Features = append(info.Features, string(feature.Bulk))
		}
	}
	if replication, exists := reply.Lookup("replication"); exists {
		role, _ := replication.Lookup("role")
		readOnly, _ := replication.Lookup("read_only")
		if replication.Kind != ReplyMap || role.Kind != ReplyBulk || readOnly.Kind != ReplyBoolean {
			return bad("replication")
		}
		switch string(role.Bulk) {
		case "primary", "follower", "mixed", "unknown":
			info.ReplicationRole = string(role.Bulk)
		default:
			return bad("replication role")
		}
		info.ReadOnly = readOnly.Bool
		if group, ok := replication.Lookup("group"); ok {
			parsed, err := parseReplicationGroup("HELLO", group)
			if err != nil {
				return err
			}
			info.ReplicationGroup = &parsed
		}
	}
	if cluster, exists := reply.Lookup("cluster"); exists && cluster.Kind != ReplyNull {
		var err error
		if info.Cluster, err = parseClusterInfo(cluster); err != nil {
			return err
		}
	}
	required := info.Supports("protocol_foundation")
	for key, target := range map[string]*uint64{"connection_id": &info.ConnectionID, "idle_timeout_ms": &info.IdleTimeoutMS} {
		r, exists := reply.Lookup(key)
		if !exists {
			if required {
				return bad(key)
			}
			continue
		}
		n, ok := r.Uint64()
		if !ok || (key == "connection_id" && n == 0) {
			return bad(key)
		}
		*target = n
	}
	options, exists := reply.Lookup("options")
	if exists {
		if options.Kind != ReplyMap {
			return bad("options")
		}
		info.Options = make(map[string]Reply, len(options.Map))
		for _, pair := range options.Map {
			if pair.Key.Kind != ReplyBulk {
				return bad("options key")
			}
			name := string(pair.Key.Bulk)
			if _, found := info.Options[name]; found {
				return bad("duplicate options key")
			}
			switch name {
			case "client_name":
				if pair.Value.Kind != ReplyBulk || !utf8.Valid(pair.Value.Bulk) {
					return bad(name)
				}
			case "statement_timeout_ms":
				if n, ok := pair.Value.Uint64(); !ok || n > 86400000 {
					return bad(name)
				}
			case "default_tag":
				if pair.Value.Kind != ReplyBulk || len(pair.Value.Bulk) > maxWriteTagBytes {
					return bad(name)
				}
			case "block_value_lookup", positionsOption:
				if pair.Value.Kind != ReplyBoolean {
					return bad(name)
				}
			}
			info.Options[name] = pair.Value
		}
	} else if required {
		return bad("options")
	}
	notApplied, exists := reply.Lookup("not_applied")
	if exists {
		if notApplied.Kind != ReplyMap {
			return bad("not_applied")
		}
		info.NotApplied = make(map[string]string, len(notApplied.Map))
		for _, pair := range notApplied.Map {
			if pair.Key.Kind != ReplyBulk || pair.Value.Kind != ReplyMap {
				return bad("not_applied entry")
			}
			reason, found := pair.Value.Lookup("reason")
			if !found || reason.Kind != ReplyBulk {
				return bad("not_applied reason")
			}
			name := string(pair.Key.Bulk)
			if _, found := info.NotApplied[name]; found {
				return bad("duplicate not_applied key")
			}
			info.NotApplied[name] = string(reason.Bulk)
		}
	} else if required {
		return bad("not_applied")
	}
	limits, exists := reply.Lookup("limits")
	if exists {
		if limits.Kind != ReplyMap {
			return bad("limits")
		}
		for key, target := range map[string]*uint64{"max_area_chunks": &info.Limits.MaxAreaChunks, "max_area_response_bytes": &info.Limits.MaxAreaResponseBytes, "txn_max_written_chunks": &info.Limits.TxnMaxWrittenChunks, "txn_max_read_chunks": &info.Limits.TxnMaxReadChunks, "max_watches": &info.Limits.MaxWatches, "max_returning_rows": &info.Limits.MaxReturningRows, "max_expression_nodes": &info.Limits.MaxExpressionNodes} {
			r, exists := limits.Lookup(key)
			n, ok := r.Uint64()
			if !exists || !ok || n == 0 {
				return bad("limits " + key)
			}
			*target = n
		}
		for key, target := range map[string]*uint64{"max_message_bytes": &info.Limits.MaxMessageBytes, "request_id_window_ms": &info.Limits.RequestIDWindowMS, "request_id_max_bytes": &info.Limits.RequestIDMaxBytes} {
			value, exists := limits.Lookup(key)
			if !exists {
				continue
			}
			n, ok := value.Uint64()
			if !ok || n == 0 {
				return bad("limits " + key)
			}
			*target = n
		}
	} else if required {
		return bad("limits")
	}
	return nil
}

func cloneReply(r Reply) Reply {
	r.Bulk = bytes.Clone(r.Bulk)
	r.Keys = maps.Clone(r.Keys)
	if r.BigNumber != nil {
		r.BigNumber, _ = r.BigInt()
	}
	r.Array = slices.Clone(r.Array)
	for i := range r.Array {
		r.Array[i] = cloneReply(r.Array[i])
	}
	r.Map = slices.Clone(r.Map)
	for i := range r.Map {
		r.Map[i].Key = cloneReply(r.Map[i].Key)
		r.Map[i].Value = cloneReply(r.Map[i].Value)
	}
	return r
}

// EnableFeature explicitly enables a monotonic storage feature in the server's
// data directory. It requires ADMIN on * and cannot disable a feature.
// Unknown names are sent to the server and rejected as INVALID_ARGUMENT.
func (c *Client) EnableFeature(ctx context.Context, name string) error {
	const command = "ENABLE FEATURE"
	if err := checkNames(command, "feature", name); err != nil {
		return err
	}
	reply, err := c.call(ctx, command+" "+name, nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, command, "OK")
}

// EnableFeature runs Client.EnableFeature on a leased client.
func (p *Pool) EnableFeature(ctx context.Context, name string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) { return struct{}{}, c.EnableFeature(ctx, name) })
	return err
}

// PoolOptions configure a [Pool]. The embedded [Options] apply to every client
// the pool creates.
type PoolOptions struct {
	Options

	// MaxConnections is the upper bound on clients the pool keeps open. It
	// must be greater than zero. With sharded tables a client has one connection
	// for each group whose ranges it uses.
	MaxConnections int
	// MinConnections is the number of warm connections [ConnectPool] opens up
	// front. It must not exceed MaxConnections.
	MinConnections int
	// AcquireTimeout bounds waiting for a free client. Zero falls back to
	// [Options.CommandTimeout] and then [DefaultTimeout]; a negative value
	// disables the wait deadline.
	AcquireTimeout time.Duration
}

// Pool is a fixed-size set of [Client] connections leased per operation.
//
// It is the recommended way to run concurrent workloads: the protocol has no
// request multiplexing, so parallelism comes from multiple sockets. Each
// client keeps its own schema cache. A Pool is safe for concurrent use.
type Pool struct {
	schemaOps      schemaGate
	clientOpts     Options
	routed         bool
	group          *groupState
	cluster        *clusterState
	positions      *positionState
	maxConnections int
	acquireTimeout time.Duration

	// idle holds ready-to-lease clients. capacity holds one token per client
	// the pool may still open; a token is consumed when a client is created
	// and returned when it is closed.
	idle     chan *Client
	capacity chan struct{}

	mu      sync.Mutex
	cond    *sync.Cond
	closed  bool
	leased  int
	clients map[*Client]struct{} // includes idle and leased clients
}

// NewPool builds a pool without opening any connection.
func NewPool(opts PoolOptions) (*Pool, error) {
	if opts.MaxConnections <= 0 {
		return nil, requestErrorf("", "MaxConnections must be > 0")
	}
	if opts.MinConnections < 0 {
		return nil, requestErrorf("", "MinConnections must be >= 0")
	}
	if opts.MinConnections > opts.MaxConnections {
		return nil, requestErrorf("", "MinConnections must be <= MaxConnections")
	}
	if opts.SingleConnection {
		return nil, requestErrorf("", "a pool opens new connections, so it cannot use SingleConnection")
	}
	// Surface malformed URIs and options now rather than on first acquire.
	resolved, err := resolveOptions(opts.Options)
	if err != nil {
		return nil, err
	}
	opts.SessionOptions = resolved.sessionOptions
	opts.Table = resolved.table
	opts.Addresses = slices.Clone(opts.Addresses)
	if opts.Group != nil {
		group := *opts.Group
		opts.Group = &group
	}

	acquireTimeout := opts.AcquireTimeout
	if acquireTimeout == 0 {
		acquireTimeout = opts.CommandTimeout
	}

	pool := &Pool{
		clientOpts:     opts.Options,
		routed:         len(resolved.addresses) != 0,
		group:          resolved.group,
		positions:      &positionState{carry: opts.ReadOwnWrites},
		maxConnections: opts.MaxConnections,
		acquireTimeout: resolveTimeout(acquireTimeout),
		idle:           make(chan *Client, opts.MaxConnections),
		capacity:       make(chan struct{}, opts.MaxConnections),
		clients:        make(map[*Client]struct{}),
	}
	if pool.group != nil {
		pool.cluster = newClusterState(pool.group)
	}
	pool.cond = sync.NewCond(&pool.mu)
	for range opts.MaxConnections {
		pool.capacity <- struct{}{}
	}
	return pool, nil
}

// ConnectPool builds a pool and opens [PoolOptions.MinConnections] warm
// connections. If any warm connection fails, the pool is closed and the error
// is returned.
func ConnectPool(ctx context.Context, opts PoolOptions) (*Pool, error) {
	pool, err := NewPool(opts)
	if err != nil {
		return nil, err
	}
	if err := pool.warm(ctx, opts.MinConnections); err != nil {
		_ = pool.Close()
		return nil, err
	}
	return pool, nil
}

func (p *Pool) warm(ctx context.Context, count int) error {
	warmed := make([]*Client, 0, count)
	for range count {
		client, err := p.newClient()
		if err != nil {
			p.releaseWarm(warmed)
			return err
		}
		<-p.capacity
		if err := client.Connect(ctx); err != nil {
			_ = p.closeClient(client)
			p.releaseWarm(warmed)
			return err
		}
		warmed = append(warmed, client)
	}
	for _, client := range warmed {
		p.idle <- client
	}
	return nil
}

func (p *Pool) releaseWarm(clients []*Client) {
	for _, client := range clients {
		p.closeClient(client)
	}
}

// Close shuts the pool down. It waits for leased clients to be returned, then
// closes every connection. A closed pool reports [ErrClosed].
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	for p.leased > 0 {
		p.cond.Wait()
	}
	p.mu.Unlock()

	// Every release has completed by now, so one drain collects both the
	// clients that were already idle and those just returned.
	var errs []error
	for {
		select {
		case client := <-p.idle:
			if err := p.closeClient(client); err != nil {
				errs = append(errs, err)
			}
		default:
			return errors.Join(errs...)
		}
	}
}

// WithClient leases one client for the duration of fn.
// In a managed group it pins all statements, including reads, to one leader
// session, and to one session of each other group whose ranges fn uses. A
// failed session cannot be replaced until fn returns.
//
// Finish all client calls before fn returns. The pool discards a closed client,
// an unfinished transaction or a lease reporting a transport failure
// ([ErrConnection], [ErrTimeout], or [ErrTLS]).
func (p *Pool) WithClient(ctx context.Context, fn func(context.Context, *Client) error) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, client *Client) (struct{}, error) {
		if p.group != nil {
			cn, err := client.connection(ctx)
			if err != nil {
				return struct{}{}, err
			}
			client.mu.Lock()
			client.lease = cn
			client.mu.Unlock()
			defer client.unlease()
		}
		return struct{}{}, fn(ctx, client)
	})
	return err
}

func withPooledClient[T any](ctx context.Context, p *Pool, fn func(context.Context, *Client) (T, error)) (value T, err error) {
	client, acquireErr := p.acquire(ctx)
	if acquireErr != nil {
		return value, acquireErr
	}

	// Deferred so a panic in fn still returns the lease; otherwise Close would
	// wait on it forever.
	defer func() { p.release(client, isTransportFailure(err)) }()
	return fn(ctx, client)
}

func (p *Pool) acquire(ctx context.Context) (*Client, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, closedError("")
	}
	p.leased++
	p.mu.Unlock()

	client, err := p.take(ctx)
	if err != nil {
		p.finishLease()
		return nil, err
	}

	// Managed operations choose a route once the statement is known.
	if p.group != nil {
		return client, nil
	}
	// A pooled client may have lost its socket while idle; Connect restores it
	// and reports a server that has become unreachable.
	if err := client.Connect(ctx); err != nil {
		p.closeClient(client)
		p.finishLease()
		return nil, err
	}
	return client, nil
}

// take returns an idle client, or creates one while the pool is below its
// connection ceiling.
func (p *Pool) take(ctx context.Context) (*Client, error) {
	select {
	case client := <-p.idle:
		return client, nil
	default:
	}

	waitCtx := ctx
	if p.acquireTimeout > 0 {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, p.acquireTimeout)
		defer cancel()
	}

	select {
	case client := <-p.idle:
		return client, nil
	case <-p.capacity:
		client, err := p.newClient()
		if err != nil {
			p.capacity <- struct{}{}
			return nil, err
		}
		return client, nil
	case <-waitCtx.Done():
		if ctx.Err() != nil {
			return nil, timeoutErrorf("ACQUIRE", ctx.Err(), "%s", ctx.Err())
		}
		return nil, timeoutErrorf("ACQUIRE", waitCtx.Err(), "pool acquire timeout after %s", p.acquireTimeout)
	}
}

func (p *Pool) release(client *Client, discard bool) {
	client.mu.Lock()
	discard = discard || client.closed || len(client.txGate) != 0
	client.mu.Unlock()
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()

	if discard || closed {
		p.closeClient(client)
	} else {
		select {
		case p.idle <- client:
		default:
			// idle is sized to MaxConnections, so this is unreachable in
			// practice; closing keeps the capacity accounting honest anyway.
			p.closeClient(client)
		}
	}
	p.finishLease()
}

func (p *Pool) finishLease() {
	p.mu.Lock()
	p.leased--
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *Pool) dedicatedClient() (*Client, error) {
	client, err := NewClient(p.clientOpts)
	if err != nil {
		return nil, err
	}
	client.opts.group = p.group
	client.cluster = p.cluster
	client.positions = p.positions
	return client, nil
}

func (p *Pool) newClient() (*Client, error) {
	client, err := p.dedicatedClient()
	if err != nil {
		return nil, err
	}
	client.pool = p
	p.mu.Lock()
	p.clients[client] = struct{}{}
	p.mu.Unlock()
	return client, nil
}

func (p *Pool) closeClient(client *Client) error {
	err := client.Close()
	p.mu.Lock()
	delete(p.clients, client)
	p.mu.Unlock()
	p.capacity <- struct{}{}
	return err
}

func isTransportFailure(err error) bool {
	return errors.Is(err, ErrConnection) || errors.Is(err, ErrTimeout) || errors.Is(err, ErrTLS)
}

// withPooledTableClient rejects an absent table selection before dialing.
func withPooledTableClient[T any](ctx context.Context, p *Pool, table string, fn func(context.Context, *Client) (T, error)) (T, error) {
	if table == "" && p.clientOpts.Table == "" {
		var zero T
		return zero, requestErrorf("", "select a table explicitly or through Options.Table or the URI path")
	}
	return withPooledClient(ctx, p, fn)
}

func (p *Pool) withTableClient(ctx context.Context, table string, fn func(context.Context, *Client) error) error {
	_, err := withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (struct{}, error) { return struct{}{}, fn(ctx, c) })
	return err
}
