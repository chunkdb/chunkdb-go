package testfixture

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

func RespBulk(payload string) string {
	return "$" + strconv.Itoa(len(payload)) + "\r\n" + payload + "\r\n"
}

func RespInt(n int64) string { return ":" + strconv.FormatInt(n, 10) + "\r\n" }

func RespArray(items ...string) string {
	return "*" + strconv.Itoa(len(items)) + "\r\n" + strings.Join(items, "")
}

// RespMap takes alternating keys (written as bulk strings) and values.
func RespMap(pairs ...string) string {
	var out strings.Builder
	fmt.Fprintf(&out, "%%%d\r\n", len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		out.WriteString(RespBulk(pairs[i]) + pairs[i+1])
	}
	return out.String()
}

func RespBool(v bool) string {
	if v {
		return "#t\r\n"
	}
	return "#f\r\n"
}

const RespNull = "_\r\n"

func FakeColumn(id int64, name, typ string, null, required bool, def string) string {
	return RespMap("id", RespInt(id), "name", RespBulk(name), "type", RespBulk(typ), "null", RespBool(null),
		"required", RespBool(required), "default", def)
}

const WatchEpoch = "0123456789abcdef0123456789abcdef"

func Push(items ...string) string { return ">" + strings.TrimPrefix(RespArray(items...), "*") }

func WatchSchemaPush(epoch string, revision, version int64, columns ...string) string {
	return Push(RespBulk("schema"), RespMap("epoch", RespBulk(epoch), "revision", RespInt(revision),
		"schema_version", RespInt(version), "dims", RespInt(2), "columns", RespArray(columns...), "chunk_columns", RespArray()))
}

func ChangePush(version int64, before, after string) string {
	return Push(RespBulk("change"), RespBulk(WatchEpoch), RespInt(11), RespInt(123), RespBulk("writer"), RespInt(version), RespArray(RespArray(RespInt(-1), RespArray(RespInt(math.MaxInt64), RespInt(3)), before, after)), RespNull, RespNull, RespArray())
}
