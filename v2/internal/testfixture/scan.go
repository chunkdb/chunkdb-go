package testfixture

import "strings"

func ScanReply(rows string, more bool, position string, floor int64) string {
	return ScanReplyAtEpoch(rows, more, position, floor, strings.Repeat("a", 32))
}

func ScanReplyAtEpoch(rows string, more bool, position string, floor int64, epoch string) string {
	return RespMap("chunks", rows, "more", RespBool(more), "epoch", RespBulk(epoch),
		"position", position, "retained_deletion_floor", RespInt(floor))
}
