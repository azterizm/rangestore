package rangestore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var allBackends = []BackendKind{
	BackendMmap,
	BackendPwriteBatched,
	BackendDirect,
}

func makeRecord(id uint64, recSize int) []byte {
	buf := make([]byte, recSize)
	binary.LittleEndian.PutUint64(buf[:8], id)
	binary.LittleEndian.PutUint64(buf[recSize-8:], id^0xdeadbeefcafebabe)
	return buf
}

func fillRecord(buf []byte, seq uint64) {
	binary.LittleEndian.PutUint64(buf[:8], seq)
	binary.LittleEndian.PutUint64(buf[len(buf)-8:], seq^0xdeadbeefcafebabe)
}

func verifyRecord(t *testing.T, rec []byte, expected uint64) {
	t.Helper()
	got := binary.LittleEndian.Uint64(rec[:8])
	tail := binary.LittleEndian.Uint64(rec[len(rec)-8:])
	if got != expected || tail != (expected^0xdeadbeefcafebabe) {
		t.Fatalf("record mismatch: got=(%d, %x), want=(%d, %x)", got, tail, expected, expected^0xdeadbeefcafebabe)
	}
}

func TestConfigValidation(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name string
		cfg  Config
	}{
		{"no_dirs", Config{RecordsPerSegment: 4}},
		{"empty_dir", Config{Dirs: []string{""}, RecordsPerSegment: 4}},
		{"bad_rec_size", Config{Dirs: []string{dir}, RecordSize: 1000, RecordsPerSegment: 4}},
		{"zero_recs", Config{Dirs: []string{dir}, RecordSize: DefaultRecordSize, RecordsPerSegment: 0}},
		{"bad_slab", Config{Dirs: []string{dir}, RecordSize: DefaultRecordSize, RecordsPerSegment: 8, Backend: BackendPwriteBatched, SlabBytes: 4096}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Open(tc.cfg)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
		})
	}
}

func TestAppendReadRoundTrip(t *testing.T) {
	for _, backend := range allBackends {
		t.Run(backend.String(), func(t *testing.T) {
			cfg := DefaultConfig([]string{t.TempDir()}, 8)
			cfg.Backend = backend
			cfg.SlabBytes = 2 * DefaultRecordSize
			cfg.NumSlabs = 2
			cfg.AnchorStride = 4

			st, err := Open(cfg)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer st.Close()

			const total = 19 // spans 3 segments (8 + 8 + 3)
			for i := uint64(0); i < total; i++ {
				rec := makeRecord(i, DefaultRecordSize)
				id, err := st.Append(rec)
				if err != nil {
					t.Fatalf("Append(%d): %v", i, err)
				}
				if id != i {
					t.Fatalf("id = %d, want %d", id, i)
				}
			}

			if got := st.OldestID(); got != 0 {
				t.Fatalf("OldestID = %d, want 0", got)
			}
			if got := st.NextID(); got != total {
				t.Fatalf("NextID = %d, want %d", got, total)
			}

			// Full cross-segment read.
			dst := make([]byte, total*DefaultRecordSize)
			n, err := st.ReadRange(0, total, dst)
			if err != nil {
				t.Fatalf("ReadRange full: %v", err)
			}
			if n != total {
				t.Fatalf("ReadRange count = %d, want %d", n, total)
			}
			for i := 0; i < total; i++ {
				verifyRecord(t, dst[i*DefaultRecordSize:(i+1)*DefaultRecordSize], uint64(i))
			}

			// Chunked read with smaller buffer.
			chunk := make([]byte, 3*DefaultRecordSize)
			n, err = st.ReadRange(5, 14, chunk)
			if err != nil || n != 3 {
				t.Fatalf("chunked ReadRange = (%d, %v), want (3, nil)", n, err)
			}
			for i := 0; i < 3; i++ {
				verifyRecord(t, chunk[i*DefaultRecordSize:(i+1)*DefaultRecordSize], uint64(5+i))
			}

			// Error contracts.
			if _, err := st.Append(make([]byte, 128)); !errors.Is(err, ErrInvalidRecordSize) {
				t.Fatalf("expected ErrInvalidRecordSize, got %v", err)
			}
			if _, err := st.ReadRange(5, 3, dst); !errors.Is(err, ErrInvalidRange) {
				t.Fatalf("expected ErrInvalidRange, got %v", err)
			}
			if _, err := st.ReadRange(0, total+1, dst); !errors.Is(err, ErrOutOfRange) {
				t.Fatalf("expected ErrOutOfRange, got %v", err)
			}
			if _, err := st.ReadRange(0, 1, make([]byte, DefaultRecordSize-1)); !errors.Is(err, ErrBufferTooSmall) {
				t.Fatalf("expected ErrBufferTooSmall, got %v", err)
			}
			if n, err := st.ReadRange(4, 4, dst); err != nil || n != 0 {
				t.Fatalf("empty range = (%d, %v), want (0, nil)", n, err)
			}

			if err := st.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if _, err := st.Append(makeRecord(99, DefaultRecordSize)); !errors.Is(err, ErrClosed) {
				t.Fatalf("Append after close = %v, want ErrClosed", err)
			}
		})
	}
}

func TestZeroAllocsHotPath(t *testing.T) {
	for _, backend := range allBackends {
		t.Run(backend.String(), func(t *testing.T) {
			cfg := DefaultConfig([]string{t.TempDir()}, 1024)
			cfg.Backend = backend
			cfg.SlabBytes = 4 * DefaultRecordSize
			cfg.NumSlabs = 4
			cfg.AnchorStride = 64

			st, err := Open(cfg)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer st.Close()

			payload := alignedAlloc(DefaultRecordSize)
			fillRecord(payload, 1)
			dst := alignedAlloc(4 * DefaultRecordSize)

			// Warm up once before measuring.
			for i := 0; i < 8; i++ {
				if _, err := st.AppendAt(payload, int64(1_000_000+i)); err != nil {
					t.Fatalf("warmup AppendAt: %v", err)
				}
			}

			var seq int64 = 100
			allocsAppend := testing.AllocsPerRun(100, func() {
				seq++
				if _, err := st.Append(payload); err != nil {
					t.Fatalf("Append: %v", err)
				}
			})
			if allocsAppend != 0 {
				t.Fatalf("Append allocs = %v, want 0", allocsAppend)
			}

			allocsAppendAt := testing.AllocsPerRun(100, func() {
				seq++
				if _, err := st.AppendAt(payload, seq); err != nil {
					t.Fatalf("AppendAt: %v", err)
				}
			})
			if allocsAppendAt != 0 {
				t.Fatalf("AppendAt allocs = %v, want 0", allocsAppendAt)
			}

			allocsRead := testing.AllocsPerRun(100, func() {
				n, err := st.ReadRange(0, 4, dst)
				if err != nil || n != 4 {
					t.Fatalf("ReadRange = (%d, %v)", n, err)
				}
			})
			if allocsRead != 0 {
				t.Fatalf("ReadRange allocs = %v, want 0", allocsRead)
			}

			allocsResolve := testing.AllocsPerRun(100, func() {
				_, _, err := st.ResolveTimeRange(210, 290)
				if err != nil {
					t.Fatalf("ResolveTimeRange: %v", err)
				}
			})
			if allocsResolve != 0 {
				t.Fatalf("ResolveTimeRange allocs = %v, want 0", allocsResolve)
			}
		})
	}

	t.Run("sharded", func(t *testing.T) {
		cfg := DefaultConfig([]string{t.TempDir()}, 512)
		cfg.Backend = BackendMmap
		sh, err := OpenSharded(ShardedConfig{Shards: 4, StoreConfig: cfg})
		if err != nil {
			t.Fatalf("OpenSharded: %v", err)
		}
		defer sh.Close()

		payload := makeRecord(7, DefaultRecordSize)
		if _, err := sh.AppendShard(0, payload); err != nil {
			t.Fatalf("warmup: %v", err)
		}
		allocs := testing.AllocsPerRun(100, func() {
			if _, err := sh.AppendShard(1, payload); err != nil {
				t.Fatalf("AppendShard: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("AppendShard allocs = %v, want 0", allocs)
		}
	})
}

type mockOffloadRecord struct {
	seg OffloadSegment
	crc uint32
}

type mockOffloader struct {
	mu          sync.Mutex
	records     []mockOffloadRecord
	ch          chan mockOffloadRecord
	blockCh     chan struct{}
	failN       atomic.Int32
	checkHeadEq bool
}

func newMockOffloader() *mockOffloader {
	return &mockOffloader{
		ch: make(chan mockOffloadRecord, 64),
	}
}

func (m *mockOffloader) Offload(ctx context.Context, seg OffloadSegment) error {
	if m.blockCh != nil {
		select {
		case <-m.blockCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if m.failN.Load() > 0 {
		if m.failN.Add(-1) >= 0 {
			return errors.New("simulated transient offload failure")
		}
	}

	rc, err := seg.Open()
	if err != nil {
		return err
	}
	defer rc.Close()

	data, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	if int64(len(data)) != seg.ByteLen {
		return fmt.Errorf("byteLen = %d, want %d", len(data), seg.ByteLen)
	}
	for i := uint64(0); i < seg.Count; i++ {
		off := int(i) * seg.RecordSize
		got := binary.LittleEndian.Uint64(data[off : off+8])
		if m.checkHeadEq {
			tail := binary.LittleEndian.Uint64(data[off+seg.RecordSize-8 : off+seg.RecordSize])
			if got == 0 || got != tail {
				return fmt.Errorf("offloaded record %d torn: head=%d tail=%d", i, got, tail)
			}
		} else if got != seg.StartID+i {
			return fmt.Errorf("offloaded record %d = %d, want %d", i, got, seg.StartID+i)
		}
	}

	sum, err := seg.CRC32()
	if err != nil {
		return err
	}
	if sum != crc32.ChecksumIEEE(data) {
		return fmt.Errorf("crc mismatch")
	}

	rec := mockOffloadRecord{seg: seg, crc: sum}
	m.mu.Lock()
	m.records = append(m.records, rec)
	m.mu.Unlock()
	m.ch <- rec
	return nil
}

func TestRingRotationAndOffloadIntegrity(t *testing.T) {
	for _, backend := range allBackends {
		t.Run(backend.String(), func(t *testing.T) {
			off := newMockOffloader()
			cfg := DefaultConfig([]string{t.TempDir(), t.TempDir()}, 8)
			cfg.Backend = backend
			cfg.SlabBytes = 2 * DefaultRecordSize
			cfg.NumSlabs = 2
			cfg.RingSize = 3
			cfg.Offloader = off
			cfg.OffloadRetryDelay = 10 * time.Millisecond

			st, err := Open(cfg)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer st.Close()

			// Write 4 full segments + 2 records = 34 records.
			// Rate-limit slightly after segment fills so mockOffloader drains ring cleanly.
			for i := uint64(0); i < 34; i++ {
				rec := makeRecord(i, DefaultRecordSize)
				for {
					id, err := st.Append(rec)
					if errors.Is(err, ErrRingFull) {
						time.Sleep(5 * time.Millisecond)
						continue
					}
					if err != nil {
						t.Fatalf("Append(%d): %v", i, err)
					}
					if id != i {
						t.Fatalf("id = %d, want %d", id, i)
					}
					break
				}
			}

			// Wait for all 4 sealed segments to offload.
			deadline := time.Now().Add(5 * time.Second)
			for st.Stats().OffloadsCompleted < 4 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			stats := st.Stats()
			if stats.OffloadsCompleted != 4 {
				t.Fatalf("OffloadsCompleted = %d, want 4", stats.OffloadsCompleted)
			}
			if stats.OldestID != 32 {
				t.Fatalf("OldestID = %d, want 32", stats.OldestID)
			}
			if _, err := st.ReadRange(0, 1, make([]byte, DefaultRecordSize)); !errors.Is(err, ErrNotLocal) {
				t.Fatalf("reading evicted record = %v, want ErrNotLocal", err)
			}
			dst := make([]byte, 2*DefaultRecordSize)
			n, err := st.ReadRange(32, 34, dst)
			if err != nil || n != 2 {
				t.Fatalf("ReadRange(32,34) = (%d, %v), want (2, nil)", n, err)
			}
			verifyRecord(t, dst[:DefaultRecordSize], 32)
			verifyRecord(t, dst[DefaultRecordSize:], 33)
		})
	}
}

func TestBackpressureAndRetry(t *testing.T) {
	off := newMockOffloader()
	off.blockCh = make(chan struct{})
	off.failN.Store(2)

	cfg := DefaultConfig([]string{t.TempDir()}, 4)
	cfg.RingSize = 3
	cfg.Offloader = off
	cfg.OffloadRetryDelay = 15 * time.Millisecond

	st, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Fill all 3 segments (12 records).
	for i := uint64(0); i < 12; i++ {
		if _, err := st.Append(makeRecord(i, DefaultRecordSize)); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
	}

	// 13th record hits ErrRingFull and sets Pressure = true.
	if _, err := st.Append(makeRecord(12, DefaultRecordSize)); !errors.Is(err, ErrRingFull) {
		t.Fatalf("expected ErrRingFull, got %v", err)
	}
	if !st.Stats().Pressure {
		t.Fatalf("expected Pressure == true")
	}

	// Unblock offloader; first 2 attempts fail, then retries succeed.
	close(off.blockCh)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := st.Append(makeRecord(12, DefaultRecordSize)); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if st.NextID() != 13 {
		t.Fatalf("NextID = %d, want 13", st.NextID())
	}
	if st.Stats().Pressure {
		t.Fatalf("expected Pressure == false after drain")
	}
	if st.Stats().OffloadErrors != 2 {
		t.Fatalf("OffloadErrors = %d, want 2", st.Stats().OffloadErrors)
	}
}

func TestTimestampAnchorsAndResolveTimeRange(t *testing.T) {
	cfg := DefaultConfig([]string{t.TempDir()}, 16)
	cfg.RingSize = 3
	cfg.AnchorStride = 4
	cfg.RejectWhenFull = false

	st, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Write 56 records across 3 segments (0..15, 16..31, 32..47, then seg0 recycled for 48..55).
	// Local IDs are 16..55 with timestamps (id+1)*1000.
	for i := uint64(0); i < 56; i++ {
		ts := int64((i + 1) * 1000)
		if _, err := st.AppendAt(makeRecord(i, DefaultRecordSize), ts); err != nil {
			t.Fatalf("AppendAt(%d): %v", i, err)
		}
	}

	if got := st.OldestTimestamp(); got != 17000 {
		t.Fatalf("OldestTimestamp = %d, want 17000", got)
	}
	if _, _, err := st.ResolveTimeRange(5000, 10000); !errors.Is(err, ErrNotLocal) {
		t.Fatalf("evicted range = %v, want ErrNotLocal", err)
	}
	if _, _, err := st.ResolveTimeRange(10000, 25000); !errors.Is(err, ErrNotLocal) {
		t.Fatalf("partially evicted range = %v, want ErrNotLocal", err)
	}
	if _, _, err := st.ResolveTimeRange(25000, 20000); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("inverted range = %v, want ErrInvalidRange", err)
	}

	// Query [22000, 35000] should conservatively bracket IDs [21..34] (since 0-indexed ID k has ts=(k+1)*1000).
	fromID, toID, err := st.ResolveTimeRange(22000, 35000)
	if err != nil {
		t.Fatalf("ResolveTimeRange: %v", err)
	}
	if fromID > 21 || toID < 35 {
		t.Fatalf("ResolveTimeRange returned [%d, %d), expected to cover [21, 35)", fromID, toID)
	}
	dst := make([]byte, int(toID-fromID)*DefaultRecordSize)
	n, err := st.ReadRange(fromID, toID, dst)
	if err != nil || n != int(toID-fromID) {
		t.Fatalf("ReadRange([%d, %d)) = (%d, %v)", fromID, toID, n, err)
	}
	for i := 0; i < n; i++ {
		verifyRecord(t, dst[i*DefaultRecordSize:(i+1)*DefaultRecordSize], fromID+uint64(i))
	}

	// Future query returns empty range [NextID, NextID).
	fFrom, fTo, err := st.ResolveTimeRange(999_000, 999_999)
	if err != nil || fFrom != fTo || fFrom != st.NextID() {
		t.Fatalf("future range = (%d, %d, %v), want (%d, %d, nil)", fFrom, fTo, err, st.NextID(), st.NextID())
	}
}

func TestCrashRecoveryAndLayoutMismatch(t *testing.T) {
	for _, backend := range allBackends {
		t.Run(backend.String(), func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultConfig([]string{dir}, 8)
			cfg.Backend = backend
			cfg.SlabBytes = 2 * DefaultRecordSize
			cfg.NumSlabs = 2
			cfg.AnchorStride = 4

			st, err := Open(cfg)
			if err != nil {
				t.Fatalf("Open 1: %v", err)
			}
			for i := uint64(0); i < 11; i++ {
				if _, err := st.AppendAt(makeRecord(i, DefaultRecordSize), int64((i+1)*100)); err != nil {
					t.Fatalf("AppendAt: %v", err)
				}
			}
			if err := st.Close(); err != nil {
				t.Fatalf("Close 1: %v", err)
			}

			// Simulate crash leftovers: stale .tmp manifest and slot 0 stuck in StateOffloading.
			if err := os.WriteFile(filepath.Join(dir, "seg-000.meta.json.tmp"), []byte("{corrupt"), 0o644); err != nil {
				t.Fatal(err)
			}
			meta0Path := filepath.Join(dir, "seg-000.meta.json")
			raw, err := os.ReadFile(meta0Path)
			if err != nil {
				t.Fatal(err)
			}
			raw = bytes.Replace(raw, []byte(`"sealed"`), []byte(`"offloading"`), 1)
			if err := os.WriteFile(meta0Path, raw, 0o644); err != nil {
				t.Fatal(err)
			}

			off := newMockOffloader()
			cfg.Offloader = off
			st2, err := Open(cfg)
			if err != nil {
				t.Fatalf("Open 2: %v", err)
			}

			// Verify demoted slot 0 was re-offloaded.
			deadline := time.Now().Add(5 * time.Second)
			for st2.Stats().OffloadsCompleted < 1 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if st2.Stats().OffloadsCompleted != 1 {
				t.Fatalf("expected re-offload of demoted slot, got %d", st2.Stats().OffloadsCompleted)
			}

			// Active slot 1 should resume at ID 11 without clobbering 8..10.
			id, err := st2.AppendAt(makeRecord(11, DefaultRecordSize), 1200)
			if err != nil || id != 11 {
				t.Fatalf("resumed AppendAt = (%d, %v), want (11, nil)", id, err)
			}
			dst := make([]byte, 4*DefaultRecordSize)
			n, err := st2.ReadRange(8, 12, dst)
			if err != nil || n != 4 {
				t.Fatalf("ReadRange(8, 12) = (%d, %v)", n, err)
			}
			for i := 0; i < 4; i++ {
				verifyRecord(t, dst[i*DefaultRecordSize:(i+1)*DefaultRecordSize], uint64(8+i))
			}
			_ = st2.Close()

			// Mismatched layout must fail with ErrLayoutMismatch.
			badCfg := cfg
			badCfg.Offloader = nil
			badCfg.RecordsPerSegment = 16
			if _, err := Open(badCfg); !errors.Is(err, ErrLayoutMismatch) {
				t.Fatalf("expected ErrLayoutMismatch, got %v", err)
			}
		})
	}
}

func TestConcurrentStressAndRace(t *testing.T) {
	for _, backend := range allBackends {
		t.Run(backend.String(), func(t *testing.T) {
			off := newMockOffloader()
			off.checkHeadEq = true
			cfg := DefaultConfig([]string{t.TempDir()}, 16)
			cfg.Backend = backend
			cfg.SlabBytes = 4 * DefaultRecordSize
			cfg.NumSlabs = 2
			cfg.RingSize = 4
			cfg.Offloader = off
			cfg.OffloadRetryDelay = 5 * time.Millisecond

			st, err := Open(cfg)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer st.Close()

			const writers = 4
			const perWriter = 40
			var writerWG sync.WaitGroup
			var readerWG sync.WaitGroup
			stopReaders := make(chan struct{})

			// Background reader checking monotonicity and payload integrity.
			readerWG.Add(1)
			go func() {
				defer readerWG.Done()
				buf := make([]byte, 8*DefaultRecordSize)
				for {
					select {
					case <-stopReaders:
						return
					default:
					}
					oldest := st.OldestID()
					next := st.NextID()
					if next > oldest {
						from := oldest
						to := from + 4
						if to > next {
							to = next
						}
						n, err := st.ReadRange(from, to, buf)
						if err == nil {
							for i := 0; i < n; i++ {
								rec := buf[i*DefaultRecordSize : (i+1)*DefaultRecordSize]
								id := binary.LittleEndian.Uint64(rec[:8])
								tail := binary.LittleEndian.Uint64(rec[DefaultRecordSize-8:])
								if id != tail {
									t.Errorf("torn record read: head=%d tail=%d", id, tail)
								}
							}
						}
					}
					time.Sleep(time.Millisecond)
				}
			}()

			var seq atomic.Uint64
			for w := 0; w < writers; w++ {
				writerWG.Add(1)
				go func() {
					defer writerWG.Done()
					payload := make([]byte, DefaultRecordSize)
					for i := 0; i < perWriter; i++ {
						tag := seq.Add(1)
						binary.LittleEndian.PutUint64(payload[:8], tag)
						binary.LittleEndian.PutUint64(payload[DefaultRecordSize-8:], tag)
						for {
							_, err := st.AppendAt(payload, int64(tag*100))
							if errors.Is(err, ErrRingFull) {
								time.Sleep(2 * time.Millisecond)
								continue
							}
							if err != nil {
								t.Errorf("AppendAt: %v", err)
								return
							}
							break
						}
					}
				}()
			}

			writerWG.Wait()
			close(stopReaders)
			readerWG.Wait()
		})
	}
}

func TestShardedStoreStress(t *testing.T) {
	cfg := DefaultConfig([]string{t.TempDir(), t.TempDir()}, 16)
	cfg.Backend = BackendPwriteBatched
	cfg.SlabBytes = 4 * DefaultRecordSize
	cfg.NumSlabs = 2

	sh, err := OpenSharded(ShardedConfig{Shards: 4, StoreConfig: cfg})
	if err != nil {
		t.Fatalf("OpenSharded: %v", err)
	}
	defer sh.Close()

	var wg sync.WaitGroup
	ids := make([][]uint64, 4)
	for s := 0; s < 4; s++ {
		shard := s
		ids[shard] = make([]uint64, 24)
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := make([]byte, DefaultRecordSize)
			for i := 0; i < 24; i++ {
				val := uint64(shard*1000 + i)
				fillRecord(rec, val)
				gid, err := sh.AppendShardAt(shard, rec, int64(val*10))
				if err != nil {
					t.Errorf("AppendShardAt: %v", err)
					return
				}
				ids[shard][i] = gid
			}
		}()
	}
	wg.Wait()

	dst := make([]byte, DefaultRecordSize)
	for s := 0; s < 4; s++ {
		for i := 0; i < 24; i++ {
			if err := sh.ReadRecord(ids[s][i], dst); err != nil {
				t.Fatalf("ReadRecord(shard=%d, i=%d): %v", s, i, err)
			}
			verifyRecord(t, dst, uint64(s*1000+i))
		}
	}
	if got := sh.Stats().RecordsAppended; got != 96 {
		t.Fatalf("RecordsAppended = %d, want 96", got)
	}
}
