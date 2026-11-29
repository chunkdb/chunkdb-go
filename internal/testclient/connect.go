package testclient

import (
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
)

func Connect(t *testing.T, server *integration.Server, configure func(*chunkdb.Options)) *chunkdb.Client {
	t.Helper()

	opts := chunkdb.Options{URI: server.URI, ConnectTimeout: 5 * time.Second, CommandTimeout: 5 * time.Second}
	if configure != nil {
		configure(&opts)
	}

	client, err := chunkdb.Connect(t.Context(), opts)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}
