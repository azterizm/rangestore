package rangestore

import (
	"fmt"
	"path/filepath"
)

const (
	shardBits     = 8
	maxShards     = 1 << shardBits
	localIDMask   = (uint64(1) << (64 - shardBits)) - 1
)

// ShardedConfig configures a ShardedStore with independent per-reactor ring stores.
type ShardedConfig struct {
	Shards      int
	StoreConfig Config
}

// ShardedStore partitions writes across N independent Stores to eliminate cross-core contention.
type ShardedStore struct {
	shards []*Store
}

// EncodeShardID packs a shard index [0, 255] and a 56-bit local ID into a single uint64.
func EncodeShardID(shard int, localID uint64) uint64 {
	return (uint64(shard&0xff) << (64 - shardBits)) | (localID & localIDMask)
}

// DecodeShardID extracts the shard index and 56-bit local ID from an encoded global ID.
func DecodeShardID(globalID uint64) (shard int, localID uint64) {
	return int(globalID >> (64 - shardBits)), globalID & localIDMask
}

// OpenSharded opens cfg.Shards independent Stores under rotated Dirs subdirectories.
func OpenSharded(cfg ShardedConfig) (*ShardedStore, error) {
	if cfg.Shards < 1 || cfg.Shards > maxShards {
		return nil, fmt.Errorf("%w: Shards (%d) must be in [1, %d]", ErrInvalidConfig, cfg.Shards, maxShards)
	}
	baseCfg := cfg.StoreConfig
	if err := baseCfg.normalize(); err != nil {
		return nil, err
	}

	shards := make([]*Store, cfg.Shards)
	closeOpened := func(n int) {
		for i := 0; i < n; i++ {
			_ = shards[i].Close()
		}
	}

	numDirs := len(baseCfg.Dirs)
	for i := 0; i < cfg.Shards; i++ {
		sc := baseCfg
		sc.Dirs = make([]string, numDirs)
		for d := 0; d < numDirs; d++ {
			root := baseCfg.Dirs[(i+d)%numDirs]
			sc.Dirs[d] = filepath.Join(root, fmt.Sprintf("shard-%02d", i))
		}
		st, err := Open(sc)
		if err != nil {
			closeOpened(i)
			return nil, err
		}
		shards[i] = st
	}
	return &ShardedStore{shards: shards}, nil
}

// NumShards returns the number of shards.
func (s *ShardedStore) NumShards() int {
	return len(s.shards)
}

// Shard returns the underlying Store for a given shard index.
func (s *ShardedStore) Shard(shard int) *Store {
	return s.shards[shard]
}

// AppendShard appends a payload to the given shard without a timestamp and returns the encoded global ID.
func (s *ShardedStore) AppendShard(shard int, payload []byte) (uint64, error) {
	return s.AppendShardAt(shard, payload, 0)
}

// AppendShardAt appends a payload with a timestamp to the given shard and returns the encoded global ID.
func (s *ShardedStore) AppendShardAt(shard int, payload []byte, tsUnixNano int64) (uint64, error) {
	if shard < 0 || shard >= len(s.shards) {
		return 0, ErrOutOfRange
	}
	localID, err := s.shards[shard].AppendAt(payload, tsUnixNano)
	if err != nil {
		return 0, err
	}
	return EncodeShardID(shard, localID), nil
}

// ReadRecord reads a single record identified by an encoded global ID into dst.
func (s *ShardedStore) ReadRecord(globalID uint64, dst []byte) error {
	shard, localID := DecodeShardID(globalID)
	if shard < 0 || shard >= len(s.shards) {
		return ErrOutOfRange
	}
	n, err := s.shards[shard].ReadRange(localID, localID+1, dst)
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrOutOfRange
	}
	return nil
}

// ReadRangeShard reads [fromLocalID, toLocalID) from a specific shard into dst.
func (s *ShardedStore) ReadRangeShard(shard int, fromLocalID, toLocalID uint64, dst []byte) (int, error) {
	if shard < 0 || shard >= len(s.shards) {
		return 0, ErrOutOfRange
	}
	return s.shards[shard].ReadRange(fromLocalID, toLocalID, dst)
}

// Stats aggregates live stats across all shards.
func (s *ShardedStore) Stats() Stats {
	var total Stats
	total.ActiveSlot = -1
	for _, sh := range s.shards {
		st := sh.Stats()
		total.SealedCount += st.SealedCount
		total.OffloadingCount += st.OffloadingCount
		total.CleanCount += st.CleanCount
		if st.Pressure {
			total.Pressure = true
		}
		total.RecordsAppended += st.RecordsAppended
		total.BytesAppended += st.BytesAppended
		total.SegmentsSealed += st.SegmentsSealed
		total.OffloadsCompleted += st.OffloadsCompleted
		total.OffloadErrors += st.OffloadErrors
	}
	return total
}

// Sync flushes all shards.
func (s *ShardedStore) Sync() error {
	var firstErr error
	for _, sh := range s.shards {
		if err := sh.Sync(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Close closes all shards.
func (s *ShardedStore) Close() error {
	var firstErr error
	for _, sh := range s.shards {
		if err := sh.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
