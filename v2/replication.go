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
	// Term is the local election term. SHOW can report it before the member
	// takes part in elections. It can be ahead of Committed.
	Term uint64
	// Role is "leader", "follower", "candidate", "learner", "removed" or
	// "fenced". It is empty before the member takes part in elections and is
	// independent of [ServerInfo.ReplicationRole].
	Role string
	// LeaderID and LeaderEndpoint are hints and are empty while unknown.
	LeaderID, LeaderEndpoint string
	// Voters is the committed roster from SHOW. Login omits all rosters.
	// During a voter change it is the old set and IncomingVoters the new one.
	Voters, IncomingVoters, Learners []ReplicationVoter
	// VotedFor is the member chosen in Term, from SHOW with elections.
	VotedFor string
	// Committed is the position reported by SHOW when log fetch or election
	// state is available. A nil pointer means no position was reported, even
	// at genesis.
	Committed *ReplicationPosition
	// Last is the durable log end, including uncommitted entries, and
	// AppliedIndex the last applied entry. SHOW reports both with elections.
	Last         *ReplicationPosition
	AppliedIndex uint64
	// Mode is "synchronous" when the leader also takes writes to tables and
	// "membership" when it takes only membership changes. It is empty on a
	// server that does not report it.
	Mode string
	// DurableIndex is the end of the synced local log and AppliedDurableIndex
	// the end of the entries that the tables hold durably. Only SHOW in the
	// synchronous mode reports them and Progress.
	DurableIndex, AppliedDurableIndex uint64
	// Progress lists the other members on the leader and is empty elsewhere.
	Progress []ReplicationProgress
}

// ReplicationProgress is the leader's view of another member. NeedsSnapshot
// reports that the member needs the leader's directory to continue.
type ReplicationProgress struct {
	MemberID      string
	MatchedIndex  uint64
	NeedsSnapshot bool
}

// ReplicationVoter is a member of the group's roster.
type ReplicationVoter struct {
	MemberID, Endpoint, PeerUser string
}

// ReplicationPosition identifies a log entry. The zero value denotes genesis.
type ReplicationPosition struct {
	Term, Index uint64
}

const showGroup = "SHOW REPLICATION GROUP"

// ShowReplicationGroup returns this server's membership, election state and
// log positions. In a managed group the read preference selects the server.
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

// AddReplicationGroupMember makes a member of the bootstrap roster a voter
// (ALTER REPLICATION GROUP ADD MEMBER). It returns once the change is
// committed. It requires ADMIN on * and the serving leader, which a managed
// group connection selects.
//
// OUTCOME_UNKNOWN with stage replication_membership can still take effect:
// check [Client.ShowReplicationGroup] on the serving leader before another
// change.
func (c *Client) AddReplicationGroupMember(ctx context.Context, memberID string) error {
	return c.alterGroup(ctx, "ADD", memberID)
}

// RemoveReplicationGroupMember removes a voter for good (ALTER REPLICATION
// GROUP REMOVE MEMBER). See [Client.AddReplicationGroupMember].
func (c *Client) RemoveReplicationGroupMember(ctx context.Context, memberID string) error {
	return c.alterGroup(ctx, "REMOVE", memberID)
}

func (c *Client) alterGroup(ctx context.Context, action, memberID string) error {
	const command = "ALTER REPLICATION GROUP"
	if err := checkNames(command, "member", memberID); err != nil {
		return err
	}
	if err := c.requireFeature(ctx, command, "quorum_failover"); err != nil {
		return err
	}
	reply, err := c.call(ctx, command+" "+action+" MEMBER "+literal(memberID), nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, command, "OK")
}

// AddReplicationGroupMember runs [Client.AddReplicationGroupMember] on a leased client.
func (p *Pool) AddReplicationGroupMember(ctx context.Context, memberID string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.AddReplicationGroupMember(ctx, memberID)
	})
	return err
}

// RemoveReplicationGroupMember runs [Client.RemoveReplicationGroupMember] on a leased client.
func (p *Pool) RemoveReplicationGroupMember(ctx context.Context, memberID string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.RemoveReplicationGroupMember(ctx, memberID)
	})
	return err
}

func parseReplicationGroup(command string, reply Reply) (ReplicationGroup, error) {
	var g ReplicationGroup
	fields, err := replyFields(command, reply)
	if err != nil {
		return g, err
	}
	if len(fields) != len(reply.Map) {
		return g, protocolErrorf(command, "duplicate replication group field")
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
		if !validGroupID(g.GroupID) || !isName(g.MemberID) || !groupHex(g.Genesis, 64) || !groupHex(g.RosterDigest, 64) {
			return g, protocolErrorf(command, "invalid group identity or digest")
		}
	}
	if _, ok := fields["term"]; ok {
		if g.Term, err = fieldUint64(command, fields, "term"); err != nil {
			return g, err
		}
	}
	if err := parseElection(command, fields, &g); err != nil {
		return g, err
	}
	if command != showGroup {
		return g, nil
	}
	err = parseGroupLog(command, fields, &g)
	return g, err
}

// parseElection reads the fields a member adds once it takes part in
// elections. Without them both fences are closed.
func parseElection(command string, fields map[string]Reply, g *ReplicationGroup) error {
	if _, ok := fields["role"]; !ok {
		if !g.WritesFenced || !g.ElectionsFenced {
			return protocolErrorf(command, "missing replication group role")
		}
		return nil
	}
	if _, ok := fields["term"]; !ok || g.State != "bootstrapped" {
		return protocolErrorf(command, "invalid election term")
	}
	for key, dst := range map[string]*string{"role": &g.Role, "leader_id": &g.LeaderID, "leader_endpoint": &g.LeaderEndpoint} {
		var err error
		if *dst, err = fieldText(command, fields, key); err != nil {
			return err
		}
	}
	if _, ok := fields["mode"]; ok {
		var err error
		if g.Mode, err = fieldText(command, fields, "mode"); err != nil {
			return err
		}
	}
	switch g.Role {
	case "leader", "follower", "learner", "candidate", "removed", "fenced":
	default:
		return protocolErrorf(command, "invalid group role")
	}
	if !g.WritesFenced && (g.ElectionsFenced || g.Role != "leader" || g.Term == 0) {
		return protocolErrorf(command, "inconsistent group write admission")
	}
	return nil
}

// parseGroupLog reads the rosters and log positions that only SHOW reports.
func parseGroupLog(command string, fields map[string]Reply, g *ReplicationGroup) error {
	for key, dst := range map[string]*[]ReplicationVoter{"voters": &g.Voters, "incoming_voters": &g.IncomingVoters, "learners": &g.Learners} {
		list, ok := fields[key]
		if !ok && key != "voters" {
			continue
		}
		if list.Kind != ReplyArray || (g.State == "bootstrap_required" && len(list.Array) != 0) {
			return protocolErrorf(command, "invalid %s", key)
		}
		*dst = make([]ReplicationVoter, len(list.Array))
		for i, entry := range list.Array {
			voter, err := replyFields(command, entry)
			if err != nil {
				return err
			}
			v := &(*dst)[i]
			for key, dst := range map[string]*string{"member_id": &v.MemberID, "endpoint": &v.Endpoint, "peer_user": &v.PeerUser} {
				if *dst, err = fieldText(command, voter, key); err != nil {
					return err
				}
			}
		}
	}
	for prefix, dst := range map[string]**ReplicationPosition{"commit": &g.Committed, "last": &g.Last} {
		_, term := fields[prefix+"_term"]
		_, index := fields[prefix+"_index"]
		if !term && !index {
			continue
		}
		t, err := fieldUint64(command, fields, prefix+"_term")
		if err != nil {
			return err
		}
		n, err := fieldUint64(command, fields, prefix+"_index")
		if err != nil {
			return err
		}
		*dst = &ReplicationPosition{Term: t, Index: n}
	}
	var err error
	if _, ok := fields["voted_for"]; ok {
		if g.VotedFor, err = fieldText(command, fields, "voted_for"); err != nil {
			return err
		}
	}
	for key, dst := range map[string]*uint64{"applied_index": &g.AppliedIndex, "durable_index": &g.DurableIndex, "applied_durable_index": &g.AppliedDurableIndex} {
		if _, ok := fields[key]; !ok {
			continue
		}
		if *dst, err = fieldUint64(command, fields, key); err != nil {
			return err
		}
	}
	progress, ok := fields["progress"]
	if !ok {
		return nil
	}
	if progress.Kind != ReplyArray {
		return protocolErrorf(command, "invalid progress")
	}
	for _, entry := range progress.Array {
		member, err := replyFields(command, entry)
		if err != nil {
			return err
		}
		var p ReplicationProgress
		if p.MemberID, err = fieldText(command, member, "member_id"); err != nil {
			return err
		}
		if p.MatchedIndex, err = fieldUint64(command, member, "matched_index"); err != nil {
			return err
		}
		if member["needs_snapshot"].Kind != ReplyBoolean {
			return protocolErrorf(command, "invalid needs_snapshot")
		}
		p.NeedsSnapshot = member["needs_snapshot"].Bool
		g.Progress = append(g.Progress, p)
	}
	return nil
}

func groupHex(s string, size int) bool {
	return len(s) == size && strings.Trim(s, "0123456789abcdef") == ""
}

func validGroupID(id string) bool {
	return groupHex(id, 32) && strings.Trim(id, "0") != ""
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
