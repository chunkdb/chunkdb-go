package testfixture

import (
	"encoding/hex"
	"strconv"
	"strings"
	"testing"
)

func AreaPageWire(rows []string, more bool, after []int64) string {
	cursor := RespNull
	if after != nil {
		axes := make([]string, len(after))
		for i, value := range after {
			axes[i] = RespInt(value)
		}
		cursor = RespArray(axes...)
	}
	return RespMap("chunks", RespArray(rows...), "more", RespBool(more), "after", cursor)
}

func CatalogEntry(kind, action, name, table, data string) string {
	return RespMap("kind", RespBulk(kind), "action", RespBulk(action), "name", RespBulk(name), "table", table, "data", data)
}

func ConnectionRow(id string) string {
	return RespMap("id", id, "user", RespNull, "peer", RespBulk("127.0.0.1:42"), "state", RespBulk("idle"), "statement", RespNull, "future", RespArray())
}

func EpochChange(epoch string) string {
	return Push(RespBulk("change"), RespBulk(epoch), RespInt(11), RespInt(123), RespNull, RespInt(1),
		RespArray(RespArray(RespInt(0), RespInt(0), RespNull, RespArray(RespInt(7)))), RespNull, RespNull, RespArray())
}

func FoundationHelloReply() string {
	return RespMap("protocol", RespInt(3), "server_version", RespBulk("test"),
		"max_line_bytes", RespInt(65536), "max_parameters", RespInt(65535),
		"max_area_chunks", RespInt(256), "max_response_bytes", RespInt(64<<20), "max_scan_limit", RespInt(1024), "server_signature", RespNull,
		"connection_id", "(18446744073709551615\r\n", "features", RespArray(
			RespBulk("future_capability"), RespBulk("protocol_foundation"), RespBulk("read_metadata"),
			RespBulk("statement_timeout"), RespBulk("write_tags"), RespBulk("slot_members"),
			RespBulk("secondary_indexes"), RespBulk("watch_channel"), RespBulk("replication_watch")),
		"options", RespMap("client_name", RespBulk("worker"),
			"statement_timeout_ms", RespInt(86400000), "future_applied", RespArray(RespBulk("opaque"))),
		"not_applied", RespMap("default_tag", RespMap("reason", RespBulk("feature_disabled"), "extra", RespInt(1)),
			"future", RespMap("reason", RespBulk("unknown_option"))),
		"replication", RespMap("role", RespBulk("mixed"), "read_only", RespBool(false), "future", RespNull),
		"future_field", RespArray(RespBool(true)),
		"idle_timeout_ms", RespInt(60000), "limits", RespMap("max_area_chunks", RespInt(256), "max_area_response_bytes", RespInt(67108864), "txn_max_written_chunks", RespInt(64), "txn_max_read_chunks", RespInt(1024), "max_watches", RespInt(64), "max_returning_rows", RespInt(65536), "max_expression_nodes", RespInt(256), "max_message_bytes", RespInt(16384), "future", RespNull))
}

func FoundationSchemaPush(dims int64) string {
	return Push(RespBulk("schema"), RespMap("epoch", RespBulk(WatchEpoch), "revision", RespInt(11), "schema_version", RespInt(2), "dims", RespInt(dims), "columns", RespArray(FakeColumn(1, "id", "u8", false, false, RespInt(0)), FakeColumn(2, "future", "new_type", false, false, RespBulk("raw"))), "chunk_columns", RespArray(FakeColumn(3, "meta", "bool", false, false, RespBool(false))), "extra", RespArray()), RespNull)
}

func ModelDescription(dims int, required bool) string {
	chunk, large := RespArray(RespInt(2), RespInt(2)), RespArray(RespInt(8), RespInt(8))
	if dims == 3 {
		chunk = RespArray(RespInt(2), RespInt(2), RespInt(2))
		large = RespArray(RespInt(8), RespInt(8), RespInt(8))
	}
	return RespMap("table", RespBulk("space"), "version", RespInt(7), "dims", RespInt(int64(dims)),
		"epoch", RespBulk(strings.Repeat("a", 32)),
		"columns", RespArray(FakeColumn(1, "n", "u8", false, false, RespInt(0))),
		"chunk_columns", RespArray(FakeColumn(1, "title", "text(8)", true, required, RespNull)),
		"chunk", chunk, "large", large,
		"options", RespMap("var_max_chunk_bytes", RespInt(1<<20)))
}

func SlotFiltersReply() string {
	return RespMap("area", RespArray(RespInt(-1), RespInt(-2), RespInt(-3), RespInt(4), RespInt(5), RespInt(6)), "columns", RespArray(RespBulk("renamed"), RespNull), "column_ids", RespArray(RespInt(7), "(18446744073709551615\r\n"), "no_before", RespBool(true), "chunks", RespBool(true), "future", RespArray(RespNull))
}

func WatchStartReply(epoch, revision string) string {
	return RespMap("epoch", RespBulk(epoch), "revision", revision)
}

func WireChunkBulk(t *testing.T, form string) string {
	t.Helper()
	data, err := hex.DecodeString(form)
	if err != nil {
		t.Fatal(err)
	}
	return RespBulk(string(data))
}

// withMapEntry adds one key and value to an encoded RESP3 map.
func WithMapEntry(t *testing.T, m, key, value string) string {
	t.Helper()
	header, rest, ok := strings.Cut(m, "\r\n")
	count, err := strconv.Atoi(strings.TrimPrefix(header, "%"))
	if !ok || err != nil || !strings.HasPrefix(header, "%") {
		t.Fatalf("not a map: %q", header)
	}
	return "%" + strconv.Itoa(count+1) + "\r\n" + rest + RespBulk(key) + value
}
