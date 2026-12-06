// Package rangestore implements a fixed-capacity ring of single-file,
// page-aligned segment buffers for fixed-size binary records (default 32,768 B).
//
// Each ring slot is backed by one pre-allocated .dat file where slot k sits at
// byte offset (k - startID) * RecordSize, eliminating per-record sidecar metadata
// writes on the hot append path. Segments progress through the lifecycle
//
//	StateClean -> StateActive -> StateSealed -> StateOffloading -> StateClean
//
// with crash recovery via per-segment .meta.json manifests written on open,
// seal, offload claim, and clean reset.
//
// Three pluggable I/O backends are provided:
//   - BackendMmap: memory-mapped segment files with msync/MADV_DONTNEED.
//   - BackendPwriteBatched: slab-buffered pwrite(2) + fadvise(DONTNEED) on Linux.
//   - BackendDirect: page-aligned O_DIRECT writes (Linux; falls back on non-Linux).
//
// For multi-core workloads, ShardedStore partitions writes across N independent
// Store instances and packs the shard index (8 bits) and local record ID
// (56 bits) into a single uint64 global ID. Optional coarse timestamp anchors
// (recorded every AnchorStride slots in RAM and persisted only on seal) allow
// ResolveTimeRange to translate [tStart, tEnd] into conservative [fromID, toID)
// bounds without a B-tree or per-record index I/O.
//
// rangestore uses only the Go standard library and has zero third-party
// runtime dependencies.
package rangestore
