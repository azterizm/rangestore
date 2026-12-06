# Changelog

All notable changes to `github.com/azterizm/rangestore` are documented in this file.

## v0.1.0 — 2026-12-06

Initial standalone release.

### Added
- `Store`: single-file, page-aligned fixed-record ring (`DefaultRecordSize = 32768`, configurable multiples of `4096` B) with `StateClean -> StateActive -> StateSealed -> StateOffloading -> StateClean` lifecycle and atomic `.meta.json` crash recovery.
- Three pluggable I/O backends: `BackendMmap` (`mmap` + `msync`/`MADV_DONTNEED`), `BackendPwriteBatched` (slab-buffered `pwrite` + `fadvise(DONTNEED)` on Linux), and `BackendDirect` (`O_DIRECT` page-aligned slab writes on Linux, fallback on non-Linux).
- `ShardedStore`: partitions writes across up to 256 independent `Store` instances with 56-bit local ID + 8-bit shard index packing (`EncodeShardID` / `DecodeShardID`).
- Coarse timestamp anchors (`AnchorStride`, default `1024`) and `ResolveTimeRange` binary search without hot-path index I/O or per-record sidecar files.
- Pluggable `Offloader` interface with `OffloadSegment.Open`, `OpenReader`, and `CRC32` helpers, plus `RejectWhenFull` backpressure (`ErrRingFull`) and `ErrNotLocal` local-retention boundary signaling.
- Zero third-party dependencies (Go standard library only); verified with `-race`, `0 allocs/op` append/read benchmarks, and Linux `amd64`/`arm64` + macOS `arm64` builds.
