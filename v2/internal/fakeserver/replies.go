package fakeserver

import (
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

// addFailoverFields appends the entries of one RESP map to another.
func AppendMapFields(base, extra string) string {
	baseHeader, baseFields, _ := strings.Cut(base, "\r\n")
	extraHeader, extraFields, _ := strings.Cut(extra, "\r\n")
	baseCount, _ := strconv.Atoi(baseHeader[1:])
	extraCount, _ := strconv.Atoi(extraHeader[1:])
	return "%" + strconv.Itoa(baseCount+extraCount) + "\r\n" + baseFields + extraFields
}

func AreaPageHello(maxBytes int64) string {
	return HelloReplyWithLimits(testfixture.RespNull, 256, maxBytes, "area_paging")
}

func EpochDescription(epoch string, version int64, column string) string {
	description := DescribeReply("world", version, []string{testfixture.FakeColumn(1, column, "u8", false, false, testfixture.RespNull)})
	if epoch == "" {
		return description
	}
	return strings.Replace(description, "%6\r\n", "%10\r\n", 1) +
		testfixture.RespBulk("epoch") + testfixture.RespBulk(epoch) + testfixture.RespBulk("revision") + testfixture.RespInt(10) +
		testfixture.RespBulk("dims") + testfixture.RespInt(2) + testfixture.RespBulk("chunk_columns") + testfixture.RespArray()
}

func FailoverHello(role string, readOnly bool, features ...string) string {
	return FailoverHelloWithSignature(testfixture.RespNull, role, readOnly, features...)
}

func FailoverHelloWithSignature(signature, role string, readOnly bool, features ...string) string {
	base := HelloReplyWith(signature, append([]string{"failover"}, features...)...)
	return AppendMapFields(base, testfixture.RespMap(
		"replication", testfixture.RespMap("role", testfixture.RespBulk(role), "read_only", testfixture.RespBool(readOnly)),
	))
}

func FailoverPeer(t *testing.T, primary *atomic.Bool, epoch, idType string, handler func(*Server, net.Conn, string), features ...string) *Server {
	t.Helper()
	return New(t, func(server *Server, conn net.Conn, command string) {
		switch VerbOf(command) {
		case "HELLO":
			role := "follower"
			if primary.Load() {
				role = "primary"
			}
			WriteRaw(conn, FailoverHello(role, false, features...))
		case "DESCRIBE":
			WriteRaw(conn, FailoverSchema(epoch, idType, !primary.Load(), false))
		default:
			handler(server, conn, command)
		}
	})
}

func FailoverSchema(epoch, idType string, follower, fenced bool) string {
	column := testfixture.FakeColumn(1, "id", idType, false, true, testfixture.RespNull)
	base := DescribeReply("world", 1, []string{column})
	if follower {
		base = strings.Replace(base, testfixture.RespBulk("options")+"%8\r\n", testfixture.RespBulk("options")+"%9\r\n"+
			testfixture.RespBulk("follower")+testfixture.RespBool(true), 1)
	}
	revision := testfixture.RespInt(10)
	fields := []string{"epoch", testfixture.RespBulk(epoch), "revision", revision}
	if fenced {
		fields[3] = testfixture.RespNull
		fields = append(fields, "fenced", testfixture.RespBulk("recovery required"))
	}
	return AppendMapFields(base, testfixture.RespMap(fields...))
}

func NewModelServer(t *testing.T, dims int, required bool) *Server {
	t.Helper()
	var mu sync.Mutex
	inTx := make(map[net.Conn]bool)
	return New(t, WithHello(func(_ *Server, conn net.Conn, line string) {
		mu.Lock()
		defer mu.Unlock()
		switch routing.Command(line) {
		case "DESCRIBE":
			WriteRaw(conn, testfixture.ModelDescription(dims, required))
		case "GET BLOCK":
			row := testfixture.RespArray(testfixture.RespInt(3))
			var envelope []string
			if strings.Contains(line, " WITH VERSION") {
				envelope = append(envelope, testfixture.RespInt(9))
			}
			if strings.Contains(line, " WITH SCHEMA") {
				envelope = append(envelope, testfixture.RespInt(7))
			}
			if len(envelope) != 0 {
				row = testfixture.RespArray(append(envelope, row)...)
			}
			WriteRaw(conn, row)
		case "GET CHUNK":
			WriteRaw(conn, testfixture.RespNull)
		case "GET AREA":
			if strings.Contains(line, " WITH SCHEMA") {
				WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(7), testfixture.RespArray()))
			} else {
				WriteRaw(conn, testfixture.RespArray())
			}
		case "SET BLOCK", "DELETE BLOCK", "SET CHUNK":
			if inTx[conn] {
				WriteRaw(conn, testfixture.RespNull)
			} else {
				WriteRaw(conn, testfixture.RespInt(8))
			}
		case "BEGIN":
			inTx[conn] = true
			WriteSimple(conn, "OK")
		case "COMMIT":
			inTx[conn] = false
			WriteRaw(conn, testfixture.RespInt(42))
		case "ROLLBACK":
			inTx[conn] = false
			WriteSimple(conn, "OK")
		default:
			WriteSimple(conn, "OK")
		}
	}))
}
