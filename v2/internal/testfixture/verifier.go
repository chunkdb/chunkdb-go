package testfixture

import (
	"encoding/base64"
	"regexp"
	"strconv"
	"testing"
)

var verifierPattern = regexp.MustCompile(`^SCRAM-SHA-256\$(\d+):([A-Za-z0-9+/=]+)\$([A-Za-z0-9+/=]+):([A-Za-z0-9+/=]+)$`)

// ParseVerifier splits a verifier into its iterations, salt, StoredKey and
// ServerKey.
func ParseVerifier(t *testing.T, verifier string) (int, []byte, []byte, []byte) {
	t.Helper()
	parts := verifierPattern.FindStringSubmatch(verifier)
	if parts == nil {
		t.Fatalf("verifier %q is not SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>", verifier)
	}
	iterations, _ := strconv.Atoi(parts[1])
	decoded := make([][]byte, 3)
	for i, part := range parts[2:] {
		var err error
		if decoded[i], err = base64.StdEncoding.DecodeString(part); err != nil {
			t.Fatalf("verifier part %q: %v", part, err)
		}
	}
	return iterations, decoded[0], decoded[1], decoded[2]
}
