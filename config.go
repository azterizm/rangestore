package rangestore

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"time"
)

const (
	DefaultRecordSize        = 32768
	DefaultRingSize          = 3
	DefaultAnchorStride      = 1024
	DefaultSlabBytes         = 1 << 20 // 1 MiB
	DefaultNumSlabs          = 4
	DefaultOffloadRetryDelay = time.Second
)

// BackendKind selects the I/O implementation for segment files.
type BackendKind uint8

const (
	BackendMmap BackendKind = iota
	BackendPwriteBatched
	BackendDirect
)

func (b BackendKind) String() string {
	switch b {
	case BackendMmap:
		return "mmap"
	case BackendPwriteBatched:
		return "pwrite-batched"
	case BackendDirect:
		return "direct"
	default:
		return fmt.Sprintf("unknown(%d)", b)
	}
}

// SegmentState tracks a ring slot through its lifecycle.
type SegmentState uint8

const (
	StateClean SegmentState = iota
	StateActive
	StateSealed
	StateOffloading
)

func (s SegmentState) String() string {
	switch s {
	case StateClean:
		return "clean"
	case StateActive:
		return "active"
	case StateSealed:
		return "sealed"
	case StateOffloading:
		return "offloading"
	default:
		return fmt.Sprintf("unknown(%d)", s)
	}
}

func (s SegmentState) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}

func (s *SegmentState) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	switch raw {
	case "clean":
		*s = StateClean
	case "active":
		*s = StateActive
	case "sealed":
		*s = StateSealed
	case "offloading":
		*s = StateOffloading
	default:
		return fmt.Errorf("%w: unknown segment state %q", ErrLayoutMismatch, raw)
	}
	return nil
}

// Anchor records a coarse (ID, Timestamp) mapping at AnchorStride intervals.
type Anchor struct {
	ID        uint64 `json:"id"`
	Timestamp int64  `json:"ts"`
}

// OffloadSegment describes a sealed segment ready for background offload.
type OffloadSegment struct {
	Slot       int
	Generation uint64
	Path       string
	StartID    uint64
	Count      uint64
	RecordSize int
	ByteLen    int64
	Anchors    []Anchor
}

type sectionReadCloser struct {
	*io.SectionReader
	f *os.File
}

func (r *sectionReadCloser) Close() error {
	return r.f.Close()
}

// Open returns a ReadCloser bounded strictly to the written ByteLen prefix of Path.
func (s OffloadSegment) Open() (io.ReadCloser, error) {
	f, err := os.Open(s.Path)
	if err != nil {
		return nil, err
	}
	return &sectionReadCloser{
		SectionReader: io.NewSectionReader(f, 0, s.ByteLen),
		f:             f,
	}, nil
}

// OpenReader returns a SectionReader over [0, ByteLen) and the underlying file.
func (s OffloadSegment) OpenReader() (*io.SectionReader, *os.File, error) {
	f, err := os.Open(s.Path)
	if err != nil {
		return nil, nil, err
	}
	return io.NewSectionReader(f, 0, s.ByteLen), f, nil
}

// CRC32 computes the IEEE CRC32 checksum of the sealed segment payload.
func (s OffloadSegment) CRC32() (uint32, error) {
	rc, err := s.Open()
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	h := crc32.NewIEEE()
	if _, err := io.Copy(h, rc); err != nil {
		return 0, err
	}
	return h.Sum32(), nil
}

// Offloader ships sealed segment payloads to external storage.
type Offloader interface {
	Offload(ctx context.Context, seg OffloadSegment) error
}

// Config configures a Store instance.
type Config struct {
	Dirs              []string
	RingSize          int
	RecordSize        int
	RecordsPerSegment uint64
	Backend           BackendKind
	SlabBytes         int
	NumSlabs          int
	AnchorStride      uint64
	SyncOnSeal        bool
	DropCacheOnClean  bool
	Offloader         Offloader
	OffloadRetryDelay time.Duration
	RejectWhenFull    bool
}

// DefaultConfig returns a Config with production defaults (32 KB records, 3-slot mmap ring).
func DefaultConfig(dirs []string, recordsPerSegment uint64) Config {
	return Config{
		Dirs:              dirs,
		RingSize:          DefaultRingSize,
		RecordSize:        DefaultRecordSize,
		RecordsPerSegment: recordsPerSegment,
		Backend:           BackendMmap,
		SlabBytes:         DefaultSlabBytes,
		NumSlabs:          DefaultNumSlabs,
		AnchorStride:      DefaultAnchorStride,
		SyncOnSeal:        true,
		DropCacheOnClean:  true,
		OffloadRetryDelay: DefaultOffloadRetryDelay,
	}
}

func (c *Config) normalize() error {
	if len(c.Dirs) == 0 {
		return fmt.Errorf("%w: at least one directory is required", ErrInvalidConfig)
	}
	for _, d := range c.Dirs {
		if d == "" {
			return fmt.Errorf("%w: empty directory path", ErrInvalidConfig)
		}
	}
	if c.RingSize == 0 {
		c.RingSize = DefaultRingSize
	}
	if c.RingSize < 1 {
		return fmt.Errorf("%w: RingSize must be >= 1", ErrInvalidConfig)
	}
	if c.RecordSize == 0 {
		c.RecordSize = DefaultRecordSize
	}
	if c.RecordSize <= 0 || c.RecordSize%4096 != 0 {
		return fmt.Errorf("%w: RecordSize (%d) must be a positive multiple of 4096", ErrInvalidConfig, c.RecordSize)
	}
	if c.RecordsPerSegment == 0 {
		return fmt.Errorf("%w: RecordsPerSegment must be > 0", ErrInvalidConfig)
	}
	segBytes := c.RecordsPerSegment * uint64(c.RecordSize)
	if segBytes/uint64(c.RecordSize) != c.RecordsPerSegment || segBytes > uint64(1<<62) {
		return fmt.Errorf("%w: segment size overflow", ErrInvalidConfig)
	}
	if c.Backend > BackendDirect {
		return fmt.Errorf("%w: unknown backend %d", ErrInvalidConfig, c.Backend)
	}
	pageSize := uint64(os.Getpagesize())
	if c.Backend == BackendMmap && segBytes%pageSize != 0 {
		return fmt.Errorf("%w: mmap segment bytes (%d) must be a multiple of page size (%d)", ErrInvalidConfig, segBytes, pageSize)
	}
	if c.SlabBytes == 0 {
		c.SlabBytes = DefaultSlabBytes
	}
	if c.Backend != BackendMmap {
		if uint64(c.SlabBytes) > segBytes {
			c.SlabBytes = int(segBytes)
		}
		if c.SlabBytes < c.RecordSize || c.SlabBytes%c.RecordSize != 0 {
			return fmt.Errorf("%w: SlabBytes (%d) must be >= RecordSize (%d) and a multiple of RecordSize", ErrInvalidConfig, c.SlabBytes, c.RecordSize)
		}
		if c.NumSlabs == 0 {
			c.NumSlabs = DefaultNumSlabs
		}
		if c.NumSlabs < 1 {
			return fmt.Errorf("%w: NumSlabs must be >= 1", ErrInvalidConfig)
		}
	}
	if c.AnchorStride == 0 {
		c.AnchorStride = DefaultAnchorStride
	}
	if c.OffloadRetryDelay <= 0 {
		c.OffloadRetryDelay = DefaultOffloadRetryDelay
	}
	return nil
}

func (c Config) segmentBytes() int64 {
	return int64(c.RecordsPerSegment) * int64(c.RecordSize)
}

// Stats reports live ring state and cumulative counters.
type Stats struct {
	ActiveSlot        int
	SealedCount       int
	OffloadingCount   int
	CleanCount        int
	Pressure          bool
	OldestID          uint64
	NextID            uint64
	OldestTimestamp   int64
	RecordsAppended   uint64
	BytesAppended     uint64
	SegmentsSealed    uint64
	OffloadsCompleted uint64
	OffloadErrors     uint64
}
