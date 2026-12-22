package chunkdb

import (
	"context"
	"strings"
)

// ReplicationGroup describes the local server's group membership. State is
// "standalone", "bootstrap_required" or "bootstrapped". The identity fields
// are populated only after bootstrap.
type ReplicationGroup struct {
	State                                    string
	WritesFenced, ElectionsFenced            bool
	GroupID, MemberID, Genesis, RosterDigest string
	// Voters is the roster from SHOW. Login omits the roster.
	Voters []ReplicationVoter
	// Committed is the position reported by SHOW when log fetch is available.
	// A nil pointer means no position was reported, even at genesis.
	Committed *ReplicationPosition
}

// ReplicationVoter is a member of the configured voting roster.
type ReplicationVoter struct {
	MemberID, Endpoint, PeerUser string
}

// ReplicationPosition identifies a log entry. The zero value denotes genesis.
type ReplicationPosition struct {
	Term, Index uint64
}

const showGroup = "SHOW REPLICATION GROUP"

// ShowReplicationGroup returns this server's membership and fetch position.
func (c *Client) ShowReplicationGroup(ctx context.Context) (ReplicationGroup, error) {
	reply, err := c.call(ctx, showGroup, nil)
	if err != nil {
		return ReplicationGroup{}, err
	}
	return parseReplicationGroup(showGroup, reply)
}

// ShowReplicationGroup runs [Client.ShowReplicationGroup] on a leased client.
func (p *Pool) ShowReplicationGroup(ctx context.Context) (ReplicationGroup, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (ReplicationGroup, error) {
		return c.ShowReplicationGroup(ctx)
	})
}

func parseReplicationGroup(command string, reply Reply) (ReplicationGroup, error) {
	var g ReplicationGroup
	fields, err := replyFields(command, reply)
	if err != nil {
		return g, err
	}
	g.State, err = fieldText(command, fields, "state")
	if err != nil {
		return g, err
	}
	switch g.State {
	case "standalone":
		return g, nil
	case "bootstrap_required", "bootstrapped":
	default:
		return g, protocolErrorf(command, "invalid replication group state")
	}
	if fields["writes_fenced"].Kind != ReplyBoolean || fields["elections_fenced"].Kind != ReplyBoolean {
		return g, protocolErrorf(command, "invalid replication group fences")
	}
	g.WritesFenced = fields["writes_fenced"].Bool
	g.ElectionsFenced = fields["elections_fenced"].Bool
	if g.State == "bootstrapped" {
		for key, dst := range map[string]*string{"group_id": &g.GroupID, "member_id": &g.MemberID, "genesis": &g.Genesis, "roster_digest": &g.RosterDigest} {
			if *dst, err = fieldText(command, fields, key); err != nil || *dst == "" {
				return g, protocolErrorf(command, "invalid %s", key)
			}
		}
		if !groupHex(g.GroupID, 32) || !groupHex(g.Genesis, 64) || !groupHex(g.RosterDigest, 64) {
			return g, protocolErrorf(command, "invalid group ID or digest")
		}
	}
	if command != showGroup {
		return g, nil
	}
	voters := fields["voters"]
	if voters.Kind != ReplyArray || (g.State == "bootstrap_required" && len(voters.Array) != 0) {
		return g, protocolErrorf(command, "invalid voters")
	}
	g.Voters = make([]ReplicationVoter, len(voters.Array))
	for i, entry := range voters.Array {
		voter, err := replyFields(command, entry)
		if err != nil {
			return g, err
		}
		v := &g.Voters[i]
		if v.MemberID, err = fieldText(command, voter, "member_id"); err != nil {
			return g, err
		}
		if v.Endpoint, err = fieldText(command, voter, "endpoint"); err != nil {
			return g, err
		}
		if v.PeerUser, err = fieldText(command, voter, "peer_user"); err != nil {
			return g, err
		}
	}
	_, term := fields["commit_term"]
	_, index := fields["commit_index"]
	if term || index {
		t, err := fieldUint64(command, fields, "commit_term")
		if err != nil {
			return g, err
		}
		n, err := fieldUint64(command, fields, "commit_index")
		if err != nil {
			return g, err
		}
		g.Committed = &ReplicationPosition{Term: t, Index: n}
	}
	return g, nil
}

func groupHex(s string, size int) bool {
	return len(s) == size && strings.Trim(s, "0123456789abcdef") == ""
}

// ReplicationPeerOptions supplies the expected group and peer identities.
// MemberID identifies the sender. ReceiverID identifies the server to dial.
type ReplicationPeerOptions struct {
	GroupID, MemberID, ReceiverID, Genesis, RosterDigest string
}

// ReplicationPeer owns a single admitted connection. It never reconnects.
// Close it before opening another session to the same receiver.
type ReplicationPeer struct {
	client   *Client
	cn       *conn
	logFetch bool
}

// OpenReplicationPeer authenticates on a separate connection to the configured
// endpoint and checks the receiver's identity. It requires a single address,
// verified TLS and a user with SCRAM channel binding enabled.
func (c *Client) OpenReplicationPeer(ctx context.Context, opts ReplicationPeerOptions) (*ReplicationPeer, error) {
	const command = "REPLICATION HELLO"
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, closedError(command)
	}
	peer := c.copyOptions()
	if len(peer.opts.addresses) != 0 || !peer.opts.tls || peer.opts.tlsInsecure || peer.opts.uri.User == "" || peer.opts.channelBinding == ChannelBindingOff {
		return nil, requestErrorf(command, "configure one endpoint with verified TLS and a channel-bound user login")
	}
	if !groupHex(opts.GroupID, 32) || !groupHex(opts.Genesis, 64) || !groupHex(opts.RosterDigest, 64) || opts.MemberID == "" || opts.ReceiverID == "" || opts.ReceiverID == opts.MemberID {
		return nil, requestErrorf(command, "supply the group ID, both digests and distinct sender and receiver IDs")
	}
	peer.opts.channelBinding = ChannelBindingRequire
	cn, err := peer.connection(ctx)
	if err != nil {
		return nil, err
	}
	p := &ReplicationPeer{client: peer, cn: cn}
	if err := p.admit(ctx, opts); err != nil {
		_ = p.Close()
		return nil, err
	}
	return p, nil
}

func (p *ReplicationPeer) admit(ctx context.Context, opts ReplicationPeerOptions) error {
	const command = "REPLICATION HELLO"
	statement := command + " " + literal(opts.GroupID) + " " + literal(opts.MemberID) + " " + literal(opts.Genesis) + " " + literal(opts.RosterDigest)
	reply, err := p.execute(ctx, command, statement)
	if err != nil {
		return err
	}
	g, err := parseReplicationGroup(command, reply)
	if err != nil {
		return err
	}
	if g.State != "bootstrapped" || g.GroupID != opts.GroupID || g.MemberID != opts.ReceiverID || g.Genesis != opts.Genesis || g.RosterDigest != opts.RosterDigest {
		return protocolErrorf(command, "replication peer identity or digests did not match")
	}
	if fetch, ok := reply.Lookup("log_fetch"); ok {
		if fetch.Kind != ReplyBoolean {
			return protocolErrorf(command, "invalid log_fetch")
		}
		p.logFetch = fetch.Bool
	}
	return nil
}

// CanFetch reports whether the receiver advertised committed log fetch.
func (p *ReplicationPeer) CanFetch() bool { return p.logFetch }

// Fetch returns the raw reply for the entry after preceding. Offset counts
// bytes in that entry. Keep the same preceding position across its fragments.
func (p *ReplicationPeer) Fetch(ctx context.Context, preceding ReplicationPosition, offset uint64) (Reply, error) {
	const command = "REPLICATION FETCH"
	if !p.logFetch {
		return Reply{}, requestErrorf(command, "this peer did not advertise log fetch")
	}
	statement := command + " " + literal(preceding.Term) + " " + literal(preceding.Index)
	if offset != 0 {
		statement += " OFFSET " + literal(offset)
	}
	return p.execute(ctx, command, statement)
}

func (p *ReplicationPeer) execute(ctx context.Context, command, statement string) (Reply, error) {
	if err := checkLimits(p.cn.info, command, statement, nil); err != nil {
		return Reply{}, err
	}
	return p.client.execOn(ctx, p.cn, command, statement, nil)
}

// Close releases the peer session.
func (p *ReplicationPeer) Close() error { return p.client.Close() }
