# rangestore

Zero-dependency Go library (`github.com/azterizm/rangestore`) implementing a fixed-capacity ring of single-file, page-aligned segment buffers for high-throughput fixed-size telemetry or WAL records (default `32,768` B = `8 × 4 KB` pages).

## Install

```bash
go get github.com/azterizm/rangestore@v0.1.0
```

Requires Go `1.26` or newer. `pkg/rangestore/go.mod` contains zero third-party `require` directives.

## Physical Layout & Design

- **One `.dat` file per ring slot:** Pre-allocated `RecordsPerSegment × RecordSize` bytes (`seg-000.dat`, `seg-001.dat`, …). Record slot `k` resides at byte offset `(k - seg.StartID) * RecordSize` (`<< 15` for 32 KB).
- **Zero hot-path sidecar I/O:** No per-record `.meta` append or B-tree on the write path. Coarse `(ID, Timestamp)` anchors are recorded in RAM every `AnchorStride` slots (default `1,024`) and persisted once per segment transition in `seg-NNN.meta.json`.
- **Segment state machine:** `StateClean -> StateActive -> StateSealed -> StateOffloading -> StateClean`. Crash recovery on `Open` demotes interrupted `StateOffloading` segments back to `StateSealed` and resumes partial active segments at their committed watermark.
- **Sharded scaling:** `ShardedStore` eliminates cross-core atomic/mutex contention by giving each reactor/core its own `Store` and encoding `(shard, localID)` into a single `uint64` (`8` shard bits + `56` local ID bits).

## Quick Start

```go
cfg := rangestore.DefaultConfig([]string{"/mnt/vol0/ring"}, 32768) // 1 GiB segments @ 32 KB
cfg.Backend = rangestore.BackendPwriteBatched
cfg.Offloader = myOffloader // optional; nil overwrites oldest sealed slot on wrap

sh, err := rangestore.OpenSharded(rangestore.ShardedConfig{
	Shards:      4,
	StoreConfig: cfg,
})
if err != nil {
	log.Fatal(err)
}
defer sh.Close()

id, err := sh.AppendShardAt(reactorID, payload32K, time.Now().UnixNano())
if errors.Is(err, rangestore.ErrRingFull) {
	// apply backpressure
}
```

See [example_test.go](example_test.go) for runnable `Store` and `ShardedStore` examples (`ResolveTimeRange`, `ReadRange`, `ErrNotLocal`).

## Empirical Backend Selection

Measured on **6 Dec 2026** (Linux `6.8.0-1062-oracle`, `VM.Standard.E5.Flex` 4 OCPU / 8 vCPU `AMD EPYC 9J14`, 32 GB RAM, 600 GB OCI 120-VPU iSCSI volume with `495.3 MiB/s` `fio` write / `534.2 MiB/s` read ceiling) and on **Apple M4** (`darwin/arm64`):

| Benchmark | Linux `tmpfs` (EPYC 9J14) | OCI 120-VPU iSCSI (EPYC 9J14) | Apple M4 APFS (`darwin/arm64`) | Allocs/op |
| :--- | ---: | ---: | ---: | ---: |
| `Append/mmap/seq` | `2,417.7 MB/s` | `9,700.4 MB/s` | `1,217.2 MB/s` | `0` |
| `Append/mmap/parallel` | `9,743.2 MB/s` | `3,294.6 MB/s` | `1,290.4 MB/s` | `0` |
| `Append/pwrite-batched/seq` | `7,099.7 MB/s` | `486.8 MB/s` | `627.3 MB/s` | `0` |
| `Append/pwrite-batched/parallel` | `8,253.3 MB/s` | `497.4 MB/s` | `875.0 MB/s` | `0` |
| `Append/direct/seq` | — | `295.0 MB/s` | `260.2 MB/s` | `0` |
| `SharedVsSharded/mmap/shared-atomic` | `9,706.6 MB/s` | `3,258.9 MB/s` | `342.8 MB/s` | `0` |
| `SharedVsSharded/mmap/sharded-stripes` | `14,378.5 MB/s` | `30,197.0 MB/s` | `202.5 MB/s` | `0` |
| `SharedVsSharded/pwrite-batched/shared-atomic` | `8,269.2 MB/s` | `489.2 MB/s` | `7,587.1 MB/s` | `0` |
| `SharedVsSharded/pwrite-batched/sharded-stripes` | `23,559.6 MB/s` | `517.5 MB/s` | `317.6 MB/s` | `0` |
| `SharedVsSharded/direct/sharded-stripes` | — | `510.1 MB/s` | `265.8 MB/s` | `0` |
| `ReadRange/mmap` (1 MiB) | `51,097.3 MB/s` | `49,816.7 MB/s` | `58,823.6 MB/s` | `0` |
| `ReadRange/pwrite-batched` (1 MiB) | `16,258.2 MB/s` | `28,363.7 MB/s` | `37,587.5 MB/s` | `0` |
| `ReadRange/direct` (1 MiB) | — | `569.3 MB/s` | `857.0 MB/s` | `0` |
| `ResolveTimeRange` | — | `20.29 ns/op` | `11.02 ns/op` | `0` |

**Choosing a backend:**
- **`BackendPwriteBatched` (recommended for production Linux + network block storage):** Tracks the real iSCSI disk ceiling (`487–517 MB/s` on 4 OCPU) with bounded kernel page-cache `Dirty` memory (`105–688 MiB` during sustained concurrent ingest + offload) and drops page-cache pages via `posix_fadvise(DONTNEED)` on segment reset.
- **`BackendMmap`:** Fastest when writes absorb into page cache (`30.2 GB/s` sharded), but pushes `Dirty` memory up to `1,573 MiB` under heavy write loops and degrades `3×` under shared-atomic cross-core contention on iSCSI (`9,700 -> 3,259 MB/s`).
- **`BackendDirect`:** Bypasses page cache completely (`295–510 MB/s` write, `569 MB/s` read on Linux iSCSI) when deterministic RAM isolation outweighs page-cache offload hits.

## Limitations & Non-Goals

- Fixed record size per `Store` (`RecordSize` must be a positive multiple of `4096` B).
- Single-node ring buffer only: no Raft, replication, or distributed clustering.
- Numeric range reads (`ReadRange`) and conservative coarse timestamp resolution (`ResolveTimeRange`) only; no secondary keys or arbitrary filters.
- Core store is payload-agnostic; per-segment integrity is exposed via `OffloadSegment.CRC32()`.

## Release Checklist (`v0.1.0`)

```bash
cd pkg/rangestore
go vet ./...
go test -race -count=1 ./...
GOOS=linux GOARCH=amd64 go build ./...
GOOS=linux GOARCH=arm64 go build ./...
# When ready to tag in a standalone repo or monorepo subpath:
# git tag v0.1.0   # (or pkg/rangestore/v0.1.0 in monorepo)
```

## License

MIT — see [LICENSE](LICENSE).
