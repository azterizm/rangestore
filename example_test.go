package rangestore_test

import (
	"errors"
	"fmt"
	"os"

	"github.com/azterizm/rangestore"
)

func ExampleStore() {
	dir, err := os.MkdirTemp("", "rangestore-example-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	cfg := rangestore.DefaultConfig([]string{dir}, 4) // 4 records per segment
	cfg.RingSize = 2
	cfg.Backend = rangestore.BackendPwriteBatched
	cfg.AnchorStride = 2
	cfg.SyncOnSeal = false

	store, err := rangestore.Open(cfg)
	if err != nil {
		panic(err)
	}
	defer store.Close()

	payload := make([]byte, rangestore.DefaultRecordSize)
	for i := 0; i < 6; i++ {
		payload[0] = byte('A' + i)
		id, err := store.AppendAt(payload, int64((i+1)*1000))
		if err != nil {
			panic(err)
		}
		if i == 0 || i == 5 {
			fmt.Printf("appended id=%d tag=%c\n", id, payload[0])
		}
	}

	fromID, toID, err := store.ResolveTimeRange(5000, 6000)
	if err != nil {
		panic(err)
	}
	dst := make([]byte, int(toID-fromID)*rangestore.DefaultRecordSize)
	n, err := store.ReadRange(fromID, toID, dst)
	if err != nil {
		panic(err)
	}
	fmt.Printf("resolved [%d,%d) read=%d first=%c\n", fromID, toID, n, dst[0])

	// Append 3 more records (IDs 6..8) so segment 0 (IDs 0..3) is recycled.
	for i := 6; i < 9; i++ {
		payload[0] = byte('A' + i)
		if _, err := store.AppendAt(payload, int64((i+1)*1000)); err != nil {
			panic(err)
		}
	}

	_, err = store.ReadRange(0, 1, dst[:rangestore.DefaultRecordSize])
	fmt.Printf("evicted id=0 err_not_local=%v\n", errors.Is(err, rangestore.ErrNotLocal))

	// Output:
	// appended id=0 tag=A
	// appended id=5 tag=F
	// resolved [4,6) read=2 first=E
	// evicted id=0 err_not_local=true
}

func ExampleShardedStore() {
	dir, err := os.MkdirTemp("", "rangestore-sharded-example-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	cfg := rangestore.DefaultConfig([]string{dir}, 8)
	cfg.RingSize = 2
	cfg.Backend = rangestore.BackendPwriteBatched
	cfg.SyncOnSeal = false

	sh, err := rangestore.OpenSharded(rangestore.ShardedConfig{
		Shards:      2,
		StoreConfig: cfg,
	})
	if err != nil {
		panic(err)
	}
	defer sh.Close()

	payload := make([]byte, rangestore.DefaultRecordSize)
	payload[0] = 'Z'
	globalID, err := sh.AppendShard(1, payload)
	if err != nil {
		panic(err)
	}
	shard, localID := rangestore.DecodeShardID(globalID)

	out := make([]byte, rangestore.DefaultRecordSize)
	if err := sh.ReadRecord(globalID, out); err != nil {
		panic(err)
	}
	fmt.Printf("shard=%d local_id=%d tag=%c\n", shard, localID, out[0])

	// Output:
	// shard=1 local_id=0 tag=Z
}
