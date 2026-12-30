package chunkdb_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
)

// documentationClient connects to the server selected by CHUNKDB_URI.
// The integration runner prepares world_go before executing these examples.
func documentationClient() (context.Context, *chunkdb.Client, func()) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	client, err := chunkdb.ConnectURI(ctx, os.Getenv("CHUNKDB_URI"))
	if err != nil {
		cancel()
		log.Fatal(err)
	}
	return ctx, client, func() { client.Close(); cancel() }
}

// ExampleClient_SetBlock is checked against docs/DATA.md by the integration runner.
func ExampleClient_SetBlock() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_SetBlock
	version, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 3, "label": "road"})
	if err != nil {
		log.Fatal(err)
	}
	block, err := client.GetBlock(ctx, "world_go", 0, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(block["tile"], block["label"])
	_, err = client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 4}, chunkdb.IfVersion(version))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("conditional write: applied")
	// docs:end ExampleClient_SetBlock
}

// ExampleClient_SetBlock_requestID is checked against docs/REQUEST_IDS.md by the integration runner.
func ExampleClient_SetBlock_requestID() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_SetBlock_requestID
	id := chunkdb.NewRequestID()
	write := func() (uint64, error) {
		return client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 3},
			chunkdb.WithID(id), chunkdb.WithIDRetries(5))
	}
	first, err := write()
	if err != nil {
		log.Fatal(err)
	}
	// The same request with the same ID writes nothing more.
	again, err := write()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("same version:", again == first)
	status, err := client.ShowCommit(ctx, id)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("durability:", status.Durability)
	// docs:end ExampleClient_SetBlock_requestID
}

// ExampleClient_GetBlocksWhere is checked against docs/DATA.md by the integration runner.
func ExampleClient_GetBlocksWhere() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_GetBlocksWhere
	if err := client.EnableFeature(ctx, "feature_activation"); err != nil {
		log.Fatal(err)
	}
	if err := client.EnableFeature(ctx, "secondary_indexes"); err != nil {
		log.Fatal(err)
	}
	const table = "lookup_demo"
	spec := chunkdb.TableSpec{
		Columns:    []chunkdb.ColumnDef{{Name: "tile", Type: chunkdb.TypeUint(8)}, {Name: "label", Type: chunkdb.TypeText(16)}},
		ChunkWidth: 2, ChunkHeight: 2,
	}
	if err := client.CreateTable(ctx, table, spec); err != nil {
		log.Fatal(err)
	}
	for x, label := range []string{"road", "roof", "road"} {
		if _, err := client.SetBlock(ctx, table, int64(x), 0, chunkdb.Record{"tile": 3, "label": label}); err != nil {
			log.Fatal(err)
		}
	}
	if err := client.CreateIndexWithOptions(ctx, table, "by_label", "label", chunkdb.IndexOptions{Prefix: 2}); err != nil {
		log.Fatal(err)
	}
	where := chunkdb.Where("label = $1", chunkdb.Arg{Column: "label", Value: "road"})
	opts := chunkdb.BlockLookupOptions{Limit: 1, Dims: 2}
	for {
		page, err := client.GetBlocksWhere(ctx, table, where, opts, "label")
		if err != nil {
			log.Fatal(err)
		}
		for _, row := range page.Rows {
			x, _ := row[0].Int64()
			y, _ := row[1].Int64()
			fmt.Println(x, y, string(row[2].Bulk))
		}
		if !page.More {
			break
		}
		opts.After = page.After
	}
	// docs:end ExampleClient_GetBlocksWhere
}

// ExampleClient_GetChunk is checked against docs/DATA.md by the integration runner.
func ExampleClient_GetChunk() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_GetChunk
	schema, err := client.Schema(ctx, "world_go")
	if err != nil {
		log.Fatal(err)
	}
	chunk := chunkdb.NewChunk(schema)
	chunk.SetBlock(0, 0, chunkdb.Record{"tile": 5, "label": "lake"})
	if _, err := client.SetChunk(ctx, "world_go", 2, 0, chunk, chunkdb.IfAbsent()); err != nil {
		log.Fatal(err)
	}
	read, err := client.GetChunk(ctx, "world_go", 2, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(read.Block(0, 0)["label"])
	area, err := client.GetArea(ctx, "world_go", 2, 0, 2, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("chunks:", len(area))
	// docs:end ExampleClient_GetChunk
}

// ExampleClient_Transaction is checked against docs/TRANSACTIONS.md by the integration runner.
func ExampleClient_Transaction() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_Transaction
	settings := chunkdb.TableSpec{
		Columns:    []chunkdb.ColumnDef{{Name: "increment", Type: chunkdb.TypeUint(8)}},
		ChunkWidth: 2, ChunkHeight: 2,
	}
	if err := client.CreateTable(ctx, "tile_settings", settings, chunkdb.IfNotExists); err != nil {
		log.Fatal(err)
	}
	if _, err := client.SetBlock(ctx, "tile_settings", 0, 0, chunkdb.Record{"increment": 1}); err != nil {
		log.Fatal(err)
	}
	version, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		rule, err := tx.GetBlock(ctx, "tile_settings", 0, 0, "increment")
		if err != nil {
			return err
		}
		if rule == nil {
			return fmt.Errorf("missing tile settings")
		}
		increment := rule["increment"].(uint64)
		for _, x := range []int64{0, 2} {
			block, err := tx.GetBlock(ctx, "world_go", x, 0)
			if err != nil {
				return err
			}
			if block == nil {
				return fmt.Errorf("missing block at %d", x)
			}
			if err := tx.SetBlock(ctx, "world_go", x, 0,
				chunkdb.Record{"tile": block["tile"].(uint64) + increment}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("committed:", version > 0)
	// docs:end ExampleClient_Transaction
}

// ExampleClient_Watch is checked against docs/CHANGE_FEED.md by the integration runner.
func ExampleClient_Watch() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_Watch
	watch, err := client.Watch(ctx, "world_go", chunkdb.WatchOptions{
		Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 1, CY1: 1},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer watch.Close()
	version, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 6})
	if err != nil {
		log.Fatal(err)
	}
	for {
		event, err := watch.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		switch event.(type) {
		case *chunkdb.ProgressEvent, *chunkdb.SchemaEvent:
			continue
		}
		change, ok := event.(*chunkdb.ChangeEvent)
		if !ok || change.Position.Epoch != watch.Start().Epoch || change.Position.Revision != version || len(change.Blocks) != 1 {
			log.Fatalf("expected the written block change, got %#v", event)
		}
		fmt.Println("tile:", change.Blocks[0].After["tile"])
		break
	}
	if err := watch.Close(); err != nil {
		log.Fatal(err)
	}
	// docs:end ExampleClient_Watch
}

// ExampleClient_SubscribeArea is checked against docs/AREA_SUBSCRIPTIONS.md by the integration runner.
func ExampleClient_SubscribeArea() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_SubscribeArea
	world, err := client.SubscribeArea(ctx, "world_go", chunkdb.AreaOptions{
		Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 1, CY1: 1},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer world.Close()
	fmt.Println("chunks:", world.Len())
	if _, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 6}); err != nil {
		log.Fatal(err)
	}
	for {
		event, err := world.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		change, ok := event.(*chunkdb.AreaChangeEvent)
		if !ok {
			continue
		}
		chunk, err := change.Chunks[0].Chunk.Decode()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("tile:", chunk.Columns["tile"][0])
		break
	}
	// docs:end ExampleClient_SubscribeArea
}

// ExampleClient_CreateSlot is checked against docs/SLOTS.md by the integration runner.
func ExampleClient_CreateSlot() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_CreateSlot
	if err := client.CreateSlot(ctx, "world_go", "consumer"); err != nil {
		log.Fatal(err)
	}
	watch, err := client.Watch(ctx, "world_go", chunkdb.WatchOptions{Slot: "consumer"})
	if err != nil {
		log.Fatal(err)
	}
	defer watch.Close()
	version, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 7})
	if err != nil {
		log.Fatal(err)
	}
	for {
		event, err := watch.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		switch event.(type) {
		case *chunkdb.ProgressEvent, *chunkdb.SchemaEvent:
			continue
		}
		change, ok := event.(*chunkdb.ChangeEvent)
		if !ok || change.Position.Epoch != watch.Start().Epoch || change.Position.Revision != version || len(change.Blocks) != 1 {
			log.Fatalf("expected the written change; rebuild after resync: %#v", event)
		}
		fmt.Println("apply:", change.Blocks[0].After["tile"])
		if err := watch.Ack(ctx, change.Position.Revision); err != nil {
			log.Fatal(err)
		}
		break
	}
	if err := watch.Close(); err != nil {
		log.Fatal(err)
	}
	if err := client.DropSlot(ctx, "world_go", "consumer"); err != nil {
		log.Fatal(err)
	}
	// docs:end ExampleClient_CreateSlot
}

// ExampleConnect is checked against docs/CONNECTIONS.md by the integration runner.
func ExampleConnect() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// docs:begin ExampleConnect
	client, err := chunkdb.Connect(ctx, chunkdb.Options{
		URI:            os.Getenv("CHUNKDB_URI"),
		ConnectTimeout: 2 * time.Second,
		CommandTimeout: 3 * time.Second,
		PipelineDepth:  4,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	if err := client.Ping(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("connected")
	// docs:end ExampleConnect
}

// This example writes to a managed group and reads from a follower, using the
// seed addresses and credentials in a chunks:// URI. A write with an unknown
// outcome is checked on the leader before the program decides what to do.
func ExampleConnect_managedGroup() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := chunkdb.Connect(ctx, chunkdb.Options{
		URI: os.Getenv("CHUNKDB_URI"),
		Group: &chunkdb.GroupOptions{
			ID:             os.Getenv("CHUNKDB_GROUP_ID"),
			ReadPreference: chunkdb.ReadPreferFollower,
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	_, err = client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"id": 42})
	var failure *chunkdb.Error
	if errors.As(err, &failure) && failure.RetryClass == chunkdb.RetryUnknownOutcome {
		// A read-write transaction reads from the leader.
		_, err = client.Transaction(ctx, func(tx *chunkdb.Tx) error {
			block, err := tx.GetBlock(ctx, "world_go", 0, 0)
			fmt.Println("write not confirmed, the leader has", block)
			return err
		})
	}
	if err != nil {
		log.Fatal(err)
	}

	// This read can come from a follower and lag behind the write.
	block, err := client.GetBlock(ctx, "world_go", 0, 0)
	if err != nil {
		log.Fatal(err)
	}
	group := client.ServerInfo().ReplicationGroup
	fmt.Println(group.MemberID, group.Role, group.Term, block)
}

// The table is divided between the groups of a cluster.
func ExampleClient_RangeMap() {
	ctx, client, close := documentationClient()
	defer close()
	ranges, err := client.RangeMap(ctx, "world_go")
	if err != nil || ranges == nil {
		log.Fatal("not sharded: ", err)
	}
	for _, r := range ranges.Ranges {
		page, err := client.ScanChunksWithOptions(ctx, "world_go", chunkdb.ScanOptions{Range: r.ID, Limit: 100})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("range", r.ID, "epoch", page.Epoch, "chunks", len(page.Chunks))
	}
}

// Without AllowSplit the client refuses a write over several ranges.
func ExampleClient_DeleteArea_split() {
	ctx, client, close := documentationClient()
	defer close()
	// The client divides the area between the groups and merges their replies.
	chunks, err := client.GetArea(ctx, "world_go", -8, -8, 7, 7)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("chunks:", len(chunks))

	// One write over several ranges is one commit for each of them.
	selector := chunkdb.ChunkSelector{Area: &chunkdb.Area{CX0: -8, CY0: -8, CX1: 7, CY1: 7}}
	result, err := client.DeleteArea(ctx, "world_go", selector, chunkdb.AreaWriteOptions{AllowSplit: true})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("deleted blocks:", result.Blocks)
}

// ExampleConnectPool is checked against docs/CONNECTIONS.md by the integration runner.
func ExampleConnectPool() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// docs:begin ExampleConnectPool
	pool, err := chunkdb.ConnectPool(ctx, chunkdb.PoolOptions{
		Options:        chunkdb.Options{URI: os.Getenv("CHUNKDB_URI")},
		MaxConnections: 2, MinConnections: 1,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("pool connected")
	// docs:end ExampleConnectPool
}

// ExampleConnect_readOwnWrites is checked against docs/CONNECTIONS.md by the integration runner.
func ExampleConnect_readOwnWrites() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// docs:begin ExampleConnect_readOwnWrites
	client, err := chunkdb.Connect(ctx, chunkdb.Options{URI: os.Getenv("CHUNKDB_URI"), ReadOwnWrites: true})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	if _, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 3}); err != nil {
		log.Fatal(err)
	}
	block, err := client.GetBlock(ctx, "world_go", 0, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("own write:", block["tile"])

	// Give the position to another client or process.
	position := client.ReadPosition().Text
	other, err := chunkdb.ConnectURI(ctx, os.Getenv("CHUNKDB_URI"))
	if err != nil {
		log.Fatal(err)
	}
	defer other.Close()
	block, err = other.GetBlock(chunkdb.AfterPosition(ctx, position), "world_go", 0, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("other client:", block["tile"])

	// Ask the leader for everything acknowledged so far.
	block, err = other.GetBlock(chunkdb.AfterLatest(ctx), "world_go", 0, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("latest:", block["tile"])
	// docs:end ExampleConnect_readOwnWrites
}

// ExampleClient_CreateUser is checked against docs/USERS.md by the integration runner.
func ExampleClient_CreateUser() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_CreateUser
	if err := client.CreateUser(ctx, "bot", "bot-password",
		chunkdb.CreateUserOptions{}); err != nil {
		log.Fatal(err)
	}
	if err := client.Grant(ctx, chunkdb.RightWrite, "world_go", "bot"); err != nil {
		log.Fatal(err)
	}
	users, err := client.Users(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, user := range users {
		if user.Name == "bot" {
			fmt.Println(user.Name, user.ManagesUsers)
		}
	}
	// docs:end ExampleClient_CreateUser
}

// ExampleParseBits is checked against docs/VALUES.md by the integration runner.
func ExampleParseBits() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleParseBits
	bits, err := chunkdb.ParseBits("1010")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(bits.Bit(0), bits.Bit(1))
	parameter, err := chunkdb.EncodeValue(chunkdb.TypeText(16), "river")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.Do(ctx, "SET BLOCK 0 0 IN world_go label=$1", parameter); err != nil {
		log.Fatal(err)
	}
	block, err := client.GetBlock(ctx, "world_go", 0, 0, "label")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(block["label"])
	// docs:end ExampleParseBits
}

// ExampleClient_Migrate is checked against docs/OPERATIONS.md by the integration runner.
func ExampleClient_Migrate() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_Migrate
	steps := []chunkdb.Migration{
		{Name: "notes_create", Statement: "CREATE TABLE notes (v u8) CHUNK 2 x 2"},
		{Name: "notes_label", Statement: "ALTER TABLE notes ADD COLUMN label text(16) NULL"},
	}
	for range 2 {
		results, err := client.Migrate(ctx, steps)
		if err != nil {
			log.Fatal(err)
		}
		for _, result := range results {
			fmt.Println(result.Name, result.Status)
		}
	}
	// docs:end ExampleClient_Migrate
}

// ExampleClient_Do_backup is checked against docs/OPERATIONS.md by the integration runner.
func ExampleClient_Do_backup() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_Do_backup
	backupName := "go-docs-" + time.Now().UTC().Format("20060102T150405.000000000Z")
	backup, err := client.Do(ctx, fmt.Sprintf("BACKUP TO '%s'", backupName))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("backup complete:", backup.Kind == chunkdb.ReplyMap)
	// docs:end ExampleClient_Do_backup
}

// ExampleClient_FlushWAL is checked against docs/OPERATIONS.md by the integration runner.
func ExampleClient_FlushWAL() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_FlushWAL
	if err := client.FlushWAL(ctx); err != nil {
		log.Fatal(err)
	}
	if err := client.Ping(ctx); err != nil {
		log.Fatal(err)
	}
	metrics, err := client.Metrics(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("metrics available:", len(metrics) > 0)
	// docs:end ExampleClient_FlushWAL
}

// ExampleClient_ShowReplicationGroup is checked against docs/CONNECTIONS.md by the integration runner.
func ExampleClient_ShowReplicationGroup() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_ShowReplicationGroup
	group, err := client.ShowReplicationGroup(ctx)
	if err != nil {
		log.Fatal(err)
	}
	switch group.State {
	case "bootstrapped":
		fmt.Println(group.MemberID, group.Role, "of", len(group.Voters), "voters, leader", group.LeaderID)
	case "standalone":
		fmt.Println("this server is in no group")
	default:
		fmt.Println("waiting for a group:", group.Reason, group.Detail)
	}
	// docs:end ExampleClient_ShowReplicationGroup
}

// This example takes member a out of a group. Member b leads afterwards, and
// d, a learner that has caught up, has the vote of a.
func ExampleClient_ReplaceReplicationGroupMember() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := chunkdb.Connect(ctx, chunkdb.Options{URI: os.Getenv("CHUNKDB_URI"), Group: &chunkdb.GroupOptions{}})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	group, err := client.LeaderReplicationGroup(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := client.TransferReplicationLeadership(ctx, "b"); err != nil {
		log.Fatal(err)
	}
	at := chunkdb.AtConfiguration(group.ConfigurationIndex)
	err = client.ReplaceReplicationGroupMember(ctx, "a", "d", at)
	if chunkdb.IsCode(err, chunkdb.CodeOutcomeUnknown) {
		// The same change at the same configuration does nothing twice.
		err = client.ReplaceReplicationGroupMember(ctx, "a", "d", at)
	}
	if err != nil && !chunkdb.IsReason(err, chunkdb.ReasonConfigurationChanged) {
		log.Fatal(err)
	}
	if group, err = client.LeaderReplicationGroup(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println(group.LeaderID, "leads", len(group.Voters), "voters")
}

var documentationExamples = map[string]func(){
	"ExampleClient_SetBlock":             ExampleClient_SetBlock,
	"ExampleClient_SetBlock_condition":   ExampleClient_SetBlock_condition,
	"ExampleClient_SetBlock_requestID":   ExampleClient_SetBlock_requestID,
	"ExampleClient_GetBlocksWhere":       ExampleClient_GetBlocksWhere,
	"ExampleClient_GetChunk":             ExampleClient_GetChunk,
	"ExampleClient_Transaction":          ExampleClient_Transaction,
	"ExampleClient_Watch":                ExampleClient_Watch,
	"ExampleClient_SubscribeArea":        ExampleClient_SubscribeArea,
	"ExampleClient_CreateSlot":           ExampleClient_CreateSlot,
	"ExampleConnect":                     ExampleConnect,
	"ExampleConnectPool":                 ExampleConnectPool,
	"ExampleConnect_readOwnWrites":       ExampleConnect_readOwnWrites,
	"ExampleClient_ShowReplicationGroup": ExampleClient_ShowReplicationGroup,
	"ExampleClient_CreateUser":           ExampleClient_CreateUser,
	"ExampleParseBits":                   ExampleParseBits,
	"ExampleClient_Migrate":              ExampleClient_Migrate,
	"ExampleClient_Do_backup":            ExampleClient_Do_backup,
	"ExampleClient_FlushWAL":             ExampleClient_FlushWAL,
	"ExampleClient_GetAreaAroundPage":    ExampleClient_GetAreaAroundPage,
}

func TestDocumentationExampleProcess(t *testing.T) {
	name := os.Getenv("CHUNKDB_DOCUMENTATION_EXAMPLE")
	if name == "" {
		t.Skip("only invoked by documentation integration runner")
	}
	example := documentationExamples[name]
	if example == nil {
		t.Fatal(fmt.Sprintf("unknown documentation example %q", name))
	}
	example()
}

// ExampleClient_GetAreaAroundPage is checked against docs/DATA.md by the integration runner.
func ExampleClient_GetAreaAroundPage() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_GetAreaAroundPage
	for _, box := range []chunkdb.Area{{CX0: 0, CY0: -1, CX1: 0, CY1: 1}, {CX0: 1, CY0: -1, CX1: 1, CY1: 1}} {
		page, err := client.GetAreaAroundPage(ctx, "world_go", 0, 0, 1, chunkdb.AreaPageOptions{Unpaged: true, Within: &box})
		if err != nil {
			log.Fatal(err)
		}
		for _, entry := range page.Chunks {
			fmt.Println("chunk", entry.CX, entry.CY)
		}
	}
	// docs:end ExampleClient_GetAreaAroundPage
}

// ExampleClient_SetBlock_condition is checked against docs/DATA.md by the integration runner.
func ExampleClient_SetBlock_condition() {
	ctx, client, close := documentationClient()
	defer close()
	// docs:begin ExampleClient_SetBlock_condition
	if _, err := client.SetBlock(ctx, "world_go", 9, 9, chunkdb.Record{"tile": 9}); err != nil {
		log.Fatal(err)
	}
	for range 2 {
		_, err := client.SetBlock(ctx, "world_go", 9, 9,
			chunkdb.Record{"tile": chunkdb.Expr("tile + $1")},
			chunkdb.If("tile < $2"),
			chunkdb.WithArgs(chunkdb.Arg{Column: "tile", Value: 1}, chunkdb.Arg{Column: "tile", Value: 10}))
		if chunkdb.IsCode(err, chunkdb.CodeConditionFailed) {
			fmt.Println("tile is already at the limit")
		} else if err != nil {
			log.Fatal(err)
		} else {
			fmt.Println("tile raised")
		}
	}
	// docs:end ExampleClient_SetBlock_condition
}
