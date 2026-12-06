package rangestore

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
)

const benchRecordsPerSeg = 4096 // 128 MiB per segment

func BenchmarkAppend(b *testing.B) {
	for _, backend := range allBackends {
		b.Run(backend.String()+"/seq", func(b *testing.B) {
			cfg := DefaultConfig([]string{b.TempDir()}, benchRecordsPerSeg)
			cfg.Backend = backend
			cfg.SyncOnSeal = false
			st, err := Open(cfg)
			if err != nil {
				b.Fatalf("Open: %v", err)
			}

			payload := alignedAlloc(DefaultRecordSize)
			fillRecord(payload, 42)
			b.SetBytes(DefaultRecordSize)
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				if _, err := st.Append(payload); err != nil {
					b.Fatalf("Append: %v", err)
				}
			}
			b.StopTimer()
			_ = st.Close()
		})

		b.Run(backend.String()+"/parallel", func(b *testing.B) {
			cfg := DefaultConfig([]string{b.TempDir()}, benchRecordsPerSeg)
			cfg.Backend = backend
			cfg.SyncOnSeal = false
			st, err := Open(cfg)
			if err != nil {
				b.Fatalf("Open: %v", err)
			}

			b.SetBytes(DefaultRecordSize)
			b.ReportAllocs()
			b.ResetTimer()

			b.RunParallel(func(pb *testing.PB) {
				payload := alignedAlloc(DefaultRecordSize)
				fillRecord(payload, 7)
				for pb.Next() {
					if _, err := st.Append(payload); err != nil {
						b.Fatalf("Append: %v", err)
					}
				}
			})
			b.StopTimer()
			_ = st.Close()
		})
	}
}

func BenchmarkSharedVsSharded(b *testing.B) {
	procs := runtime.GOMAXPROCS(0)
	for _, backend := range allBackends {
		b.Run(fmt.Sprintf("%s/shared-atomic-%dc", backend.String(), procs), func(b *testing.B) {
			cfg := DefaultConfig([]string{b.TempDir()}, benchRecordsPerSeg)
			cfg.Backend = backend
			cfg.SyncOnSeal = false
			st, err := Open(cfg)
			if err != nil {
				b.Fatalf("Open: %v", err)
			}

			b.SetBytes(DefaultRecordSize)
			b.ReportAllocs()
			b.ResetTimer()

			b.RunParallel(func(pb *testing.PB) {
				payload := alignedAlloc(DefaultRecordSize)
				fillRecord(payload, 1)
				for pb.Next() {
					if _, err := st.Append(payload); err != nil {
						b.Fatalf("Append: %v", err)
					}
				}
			})
			b.StopTimer()
			_ = st.Close()
		})

		b.Run(fmt.Sprintf("%s/sharded-stripes-%dc", backend.String(), procs), func(b *testing.B) {
			cfg := DefaultConfig([]string{b.TempDir()}, benchRecordsPerSeg/2)
			cfg.Backend = backend
			cfg.SyncOnSeal = false
			sh, err := OpenSharded(ShardedConfig{Shards: procs, StoreConfig: cfg})
			if err != nil {
				b.Fatalf("OpenSharded: %v", err)
			}

			var nextShard atomic.Int64
			b.SetBytes(DefaultRecordSize)
			b.ReportAllocs()
			b.ResetTimer()

			b.RunParallel(func(pb *testing.PB) {
				sid := int(nextShard.Add(1)-1) % procs
				payload := alignedAlloc(DefaultRecordSize)
				fillRecord(payload, uint64(sid))
				for pb.Next() {
					if _, err := sh.AppendShard(sid, payload); err != nil {
						b.Fatalf("AppendShard: %v", err)
					}
				}
			})
			b.StopTimer()
			_ = sh.Close()
		})
	}
}

func BenchmarkReadRange(b *testing.B) {
	const batchRecs = 32 // 1 MiB read
	for _, backend := range allBackends {
		b.Run(backend.String(), func(b *testing.B) {
			cfg := DefaultConfig([]string{b.TempDir()}, 1024)
			cfg.Backend = backend
			cfg.SyncOnSeal = false
			st, err := Open(cfg)
			if err != nil {
				b.Fatalf("Open: %v", err)
			}

			payload := alignedAlloc(DefaultRecordSize)
			fillRecord(payload, 99)
			for i := 0; i < 512; i++ {
				if _, err := st.Append(payload); err != nil {
					b.Fatalf("Append: %v", err)
				}
			}

			dst := alignedAlloc(batchRecs * DefaultRecordSize)
			b.SetBytes(int64(len(dst)))
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				from := uint64((i * batchRecs) % (512 - batchRecs))
				n, err := st.ReadRange(from, from+batchRecs, dst)
				if err != nil || n != batchRecs {
					b.Fatalf("ReadRange: (%d, %v)", n, err)
				}
			}
			b.StopTimer()
			_ = st.Close()
		})
	}
}

func BenchmarkResolveTimeRange(b *testing.B) {
	cfg := DefaultConfig([]string{b.TempDir()}, 4096)
	cfg.AnchorStride = 1024
	st, err := Open(cfg)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}

	payload := alignedAlloc(DefaultRecordSize)
	for i := 0; i < 4096; i++ {
		if _, err := st.AppendAt(payload, int64((i+1)*1000)); err != nil {
			b.Fatalf("AppendAt: %v", err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := st.ResolveTimeRange(1_500_000, 2_500_000); err != nil {
			b.Fatalf("ResolveTimeRange: %v", err)
		}
	}
	b.StopTimer()
	_ = st.Close()
}
