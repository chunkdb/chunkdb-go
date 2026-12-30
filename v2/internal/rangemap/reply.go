package rangemap

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

const (
	maxGroups    = 256
	maxEndpoints = 64
	maxTables    = 64
	maxName      = 64
	// The name of a part adds the range ID.
	maxTableName = 47
)

var (
	idPattern       = regexp.MustCompile(`^[0-9a-f]{32}$`)
	namePattern     = regexp.MustCompile(`^[a-z0-9_][a-z0-9_-]*$`)
	endpointPattern = regexp.MustCompile(`^chunks://[!-~]+$`)
)

func validID(id string) bool { return idPattern.MatchString(id) && strings.Trim(id, "0") != "" }

func validName(name string, limit int) bool {
	return len(name) <= limit && namePattern.MatchString(name)
}

// An endpoint has only a host and a port.
func validEndpoint(uri string) bool {
	if len(uri) > 255 || !endpointPattern.MatchString(uri) {
		return false
	}
	host := strings.TrimSuffix(uri[len("chunks://"):], "/")
	return host != "" && !strings.ContainsAny(host, `,/@?#%\`)
}

// Decode reads the reply that describes one map:
//
//	cluster     32 hexadecimal digits
//	version     unsigned, at least 1
//	map         name
//	dimensions  2 or 3
//	tables      array of names
//	groups      array of maps with id, name and endpoints
//	nodes       array in preorder: [axis, at] for a split, [3, range, group ID] for a leaf
//
// It skips unknown fields.
func Decode(reply wire.Reply) (*Map, error) {
	m, err := decode(reply)
	if err != nil {
		return nil, fmt.Errorf("invalid range map: %w", err)
	}
	return m, nil
}

func decode(reply wire.Reply) (*Map, error) {
	values, err := fields(reply, "cluster", "version", "map", "dimensions", "tables", "groups", "nodes")
	if err != nil {
		return nil, err
	}
	m := &Map{Cluster: text(values[0]), Name: text(values[2])}
	if !validID(m.Cluster) {
		return nil, errors.New("invalid cluster")
	}
	version, ok := values[1].Uint64()
	if !ok || version == 0 {
		return nil, errors.New("invalid version")
	}
	m.Version = version
	if !validName(m.Name, maxName) {
		return nil, errors.New("invalid name")
	}
	dims, _ := values[3].Int64()
	if dims != 2 && dims != 3 {
		return nil, errors.New("a map has two or three dimensions")
	}
	m.Dims = int(dims)

	tables, err := array(values[4], 0, maxTables, "tables")
	if err != nil {
		return nil, err
	}
	for _, item := range tables {
		name := text(item)
		if !validName(name, maxTableName) || slices.Contains(m.tables, name) {
			return nil, errors.New("invalid or repeated table")
		}
		m.tables = append(m.tables, name)
	}
	if err := m.decodeGroups(values[5]); err != nil {
		return nil, err
	}
	items, err := array(values[6], 1, 2*maxRanges-1, "nodes")
	if err != nil {
		return nil, err
	}
	nodes := make([]node, len(items))
	for i, item := range items {
		if nodes[i], ok = decodeNode(item); !ok {
			return nil, errors.New("invalid node")
		}
	}
	return m, m.setNodes(nodes)
}

func (m *Map) decodeGroups(reply wire.Reply) error {
	items, err := array(reply, 1, maxGroups, "groups")
	if err != nil {
		return err
	}
	m.groups = make(map[string]Group, len(items))
	names := make(map[string]bool, len(items))
	for _, item := range items {
		values, err := fields(item, "id", "name", "endpoints")
		if err != nil {
			return err
		}
		group := Group{ID: text(values[0]), Name: text(values[1])}
		if _, known := m.groups[group.ID]; known || !validID(group.ID) || names[group.Name] || !validName(group.Name, maxName) {
			return errors.New("invalid or repeated group")
		}
		endpoints, err := array(values[2], 1, maxEndpoints, "endpoints")
		if err != nil {
			return err
		}
		for _, item := range endpoints {
			uri := text(item)
			if !validEndpoint(uri) {
				return errors.New("invalid endpoint")
			}
			group.Endpoints = append(group.Endpoints, uri)
		}
		m.groups[group.ID], names[group.Name] = group, true
	}
	return nil
}

func decodeNode(reply wire.Reply) (node, bool) {
	if reply.Kind != wire.ReplyArray || len(reply.Array) < 2 {
		return node{}, false
	}
	axis, ok := reply.Array[0].Int64()
	if !ok || axis < 0 || axis > leafAxis {
		return node{}, false
	}
	n := node{axis: int(axis)}
	if axis == leafAxis {
		if len(reply.Array) != 3 {
			return node{}, false
		}
		n.rng, ok = reply.Array[1].Uint64()
		n.group = text(reply.Array[2])
		return n, ok
	}
	n.at, ok = reply.Array[1].Int64()
	return n, ok && len(reply.Array) == 2
}

// fields returns the values of the named keys, each of which occurs once.
func fields(reply wire.Reply, names ...string) ([]wire.Reply, error) {
	if reply.Kind != wire.ReplyMap {
		return nil, errors.New("expected a map")
	}
	values := make([]wire.Reply, len(names))
	for _, entry := range reply.Map {
		i := slices.Index(names, text(entry.Key))
		if i < 0 {
			continue
		}
		if values[i].Kind != 0 {
			return nil, fmt.Errorf("repeated field %s", names[i])
		}
		values[i] = entry.Value
	}
	for i, value := range values {
		if value.Kind == 0 {
			return nil, fmt.Errorf("missing field %s", names[i])
		}
	}
	return values, nil
}

func array(reply wire.Reply, least, most int, what string) ([]wire.Reply, error) {
	if reply.Kind != wire.ReplyArray || len(reply.Array) < least || len(reply.Array) > most {
		return nil, fmt.Errorf("%s needs an array of %d to %d items", what, least, most)
	}
	return reply.Array, nil
}

// text returns "" for a reply that is not a string. No field here can be empty.
func text(reply wire.Reply) string {
	switch reply.Kind {
	case wire.ReplyBulk:
		return string(reply.Bulk)
	case wire.ReplySimple:
		return reply.Text
	}
	return ""
}
