package rangestore

import "errors"

var (
	// ErrInvalidConfig indicates an invalid Store or ShardedStore configuration.
	ErrInvalidConfig = errors.New("rangestore: invalid configuration")
	// ErrInvalidRecordSize indicates payload or destination length does not match RecordSize.
	ErrInvalidRecordSize = errors.New("rangestore: invalid record size")
	// ErrNotLocal indicates requested IDs or timestamps have been evicted from local ring segments.
	ErrNotLocal = errors.New("rangestore: requested range is no longer local")
	// ErrOutOfRange indicates requested IDs are beyond the current NextID watermark.
	ErrOutOfRange = errors.New("rangestore: requested range exceeds NextID")
	// ErrInvalidRange indicates from > to in a range query.
	ErrInvalidRange = errors.New("rangestore: invalid range bounds")
	// ErrBufferTooSmall indicates dst cannot hold at least one RecordSize record.
	ErrBufferTooSmall = errors.New("rangestore: destination buffer smaller than record size")
	// ErrRingFull indicates all ring slots are occupied and un-offloaded.
	ErrRingFull = errors.New("rangestore: ring full awaiting offload")
	// ErrClosed indicates operations on a closed Store.
	ErrClosed = errors.New("rangestore: store is closed")
	// ErrLayoutMismatch indicates an existing segment manifest does not match Config.
	ErrLayoutMismatch = errors.New("rangestore: existing segment layout mismatch")
)
