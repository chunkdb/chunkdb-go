package endpoint

import "testing"

func TestParseOrderedEndpoints(t *testing.T) {
	parsed, err := Parse("chunks://u,p:s%40f@leader,[::1]:4243,replica/world,grid")
	if err != nil {
		t.Fatal(err)
	}
	if !parsed.Secure || parsed.User != "u,p" || parsed.Password != "s@f" || parsed.Host != "leader" ||
		parsed.Port != DefaultPort || parsed.Path != "/world,grid" || parsed.OtherAddresses != "[::1]:4243,replica:4242" {
		t.Fatalf("unexpected endpoint components: %+v", parsed)
	}
}

func TestNormalizeAddressesRejectsDuplicateEndpoints(t *testing.T) {
	if _, err := NormalizeAddresses([]string{"host", "host:4242"}); err == nil {
		t.Fatal("accepted a duplicate of the default port")
	}
}
