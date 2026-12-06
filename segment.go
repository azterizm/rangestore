package rangestore

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"
)

const commitWin = 4096

type segmentManifest struct {
	Version    int          `json:"version"`
	Slot       int          `json:"slot"`
	State      SegmentState `json:"state"`
	RecordSize int          `json:"record_size"`
	Capacity   uint64       `json:"capacity"`
	StartID    uint64       `json:"start_id"`
	Count      uint64       `json:"count"`
	Generation uint64       `json:"generation"`
	HasTS      bool         `json:"has_ts,omitempty"`
	MinTS      int64        `json:"min_ts,omitempty"`
	MaxTS      int64        `json:"max_ts,omitempty"`
	Anchors    []Anchor     `json:"anchors,omitempty"`
}

type segment struct {
	slot         int
	dataPath     string
	metaPath     string
	recordSize   int
	capacity     uint64
	anchorStride uint64
	backend      ioBackend

	state      SegmentState
	startID    uint64
	generation uint64

	reserved     atomic.Uint64
	committed    atomic.Uint64
	commitMu     sync.Mutex
	commitCond   *sync.Cond
	committedVal uint64
	doneBits     [commitWin / 64]uint64

	hasTS    atomic.Bool
	minTS    atomic.Int64
	maxTS    atomic.Int64
	anchorMu sync.RWMutex
	anchors  []Anchor
}

func newSegment(slot int, dataPath, metaPath string, cfg Config, backend ioBackend) *segment {
	capAnchors := int(cfg.RecordsPerSegment/cfg.AnchorStride) + 2
	s := &segment{
		slot:         slot,
		dataPath:     dataPath,
		metaPath:     metaPath,
		recordSize:   cfg.RecordSize,
		capacity:     cfg.RecordsPerSegment,
		anchorStride: cfg.AnchorStride,
		backend:      backend,
		state:        StateClean,
		anchors:      make([]Anchor, 0, capAnchors),
	}
	s.commitCond = sync.NewCond(&s.commitMu)
	s.minTS.Store(math.MaxInt64)
	s.maxTS.Store(math.MinInt64)
	return s
}

func (s *segment) resetForActive(startID, generation uint64) {
	s.state = StateActive
	s.startID = startID
	s.generation = generation
	s.reserved.Store(0)
	s.committed.Store(0)

	s.commitMu.Lock()
	s.committedVal = 0
	clear(s.doneBits[:])
	s.commitMu.Unlock()

	s.hasTS.Store(false)
	s.minTS.Store(math.MaxInt64)
	s.maxTS.Store(math.MinInt64)
	s.anchorMu.Lock()
	s.anchors = s.anchors[:0]
	s.anchorMu.Unlock()
}

func (s *segment) resetToClean() {
	s.state = StateClean
	s.startID = 0
	s.generation = 0
	s.reserved.Store(0)
	s.committed.Store(0)

	s.commitMu.Lock()
	s.committedVal = 0
	clear(s.doneBits[:])
	s.commitMu.Unlock()

	s.hasTS.Store(false)
	s.minTS.Store(math.MaxInt64)
	s.maxTS.Store(math.MinInt64)
	s.anchorMu.Lock()
	s.anchors = s.anchors[:0]
	s.anchorMu.Unlock()
}

func (s *segment) markCommitted(slot uint64) {
	s.commitMu.Lock()
	for slot >= s.committedVal+commitWin {
		s.commitCond.Wait()
	}
	idx := slot & (commitWin - 1)
	s.doneBits[idx>>6] |= uint64(1) << (idx & 63)
	advanced := false
	for {
		c := s.committedVal
		ci := c & (commitWin - 1)
		mask := uint64(1) << (ci & 63)
		if s.doneBits[ci>>6]&mask == 0 {
			break
		}
		s.doneBits[ci>>6] &^= mask
		s.committedVal = c + 1
		advanced = true
	}
	if advanced {
		s.committed.Store(s.committedVal)
		s.commitCond.Broadcast()
	}
	s.commitMu.Unlock()
}

func (s *segment) recordTimestamp(slot uint64, ts int64) {
	if ts == 0 {
		return
	}
	s.hasTS.Store(true)
	for {
		cur := s.minTS.Load()
		if ts >= cur || s.minTS.CompareAndSwap(cur, ts) {
			break
		}
	}
	for {
		cur := s.maxTS.Load()
		if ts <= cur || s.maxTS.CompareAndSwap(cur, ts) {
			break
		}
	}
	if slot == 0 || slot%s.anchorStride == 0 {
		a := Anchor{ID: s.startID + slot, Timestamp: ts}
		s.anchorMu.Lock()
		s.anchors = append(s.anchors, a)
		for i := len(s.anchors) - 1; i > 0 && s.anchors[i].ID < s.anchors[i-1].ID; i-- {
			s.anchors[i], s.anchors[i-1] = s.anchors[i-1], s.anchors[i]
		}
		s.anchorMu.Unlock()
	}
}

func (s *segment) saveManifest() error {
	s.anchorMu.RLock()
	var anchorsCopy []Anchor
	if len(s.anchors) > 0 {
		anchorsCopy = make([]Anchor, len(s.anchors))
		copy(anchorsCopy, s.anchors)
	}
	s.anchorMu.RUnlock()

	m := segmentManifest{
		Version:    1,
		Slot:       s.slot,
		State:      s.state,
		RecordSize: s.recordSize,
		Capacity:   s.capacity,
		StartID:    s.startID,
		Count:      s.committed.Load(),
		Generation: s.generation,
		HasTS:      s.hasTS.Load(),
		Anchors:    anchorsCopy,
	}
	if m.HasTS {
		m.MinTS = s.minTS.Load()
		m.MaxTS = s.maxTS.Load()
	}

	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}

	tmpPath := s.metaPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, s.metaPath)
}

func (s *segment) loadManifest() (bool, error) {
	_ = os.Remove(s.metaPath + ".tmp")

	raw, err := os.ReadFile(s.metaPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}

	var m segmentManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return false, fmt.Errorf("%w: corrupt manifest %s: %v", ErrLayoutMismatch, s.metaPath, err)
	}
	if m.Version != 1 || m.RecordSize != s.recordSize || m.Capacity != s.capacity || m.Slot != s.slot {
		return false, fmt.Errorf("%w: manifest mismatch on slot %d", ErrLayoutMismatch, s.slot)
	}
	if m.Count > s.capacity {
		return false, fmt.Errorf("%w: manifest count %d > capacity %d", ErrLayoutMismatch, m.Count, s.capacity)
	}

	s.state = m.State
	s.startID = m.StartID
	s.generation = m.Generation
	s.reserved.Store(m.Count)
	s.committed.Store(m.Count)

	s.commitMu.Lock()
	s.committedVal = m.Count
	clear(s.doneBits[:])
	s.commitMu.Unlock()

	s.anchorMu.Lock()
	s.anchors = append(s.anchors[:0], m.Anchors...)
	s.anchorMu.Unlock()

	if m.HasTS {
		s.hasTS.Store(true)
		s.minTS.Store(m.MinTS)
		s.maxTS.Store(m.MaxTS)
	} else if len(m.Anchors) > 0 {
		s.hasTS.Store(true)
		minT, maxT := m.Anchors[0].Timestamp, m.Anchors[0].Timestamp
		for _, a := range m.Anchors[1:] {
			if a.Timestamp < minT {
				minT = a.Timestamp
			}
			if a.Timestamp > maxT {
				maxT = a.Timestamp
			}
		}
		s.minTS.Store(minT)
		s.maxTS.Store(maxT)
	} else {
		s.hasTS.Store(false)
		s.minTS.Store(math.MaxInt64)
		s.maxTS.Store(math.MinInt64)
	}
	return true, nil
}

func (s *segment) offloadDescriptor() OffloadSegment {
	count := s.committed.Load()
	s.anchorMu.RLock()
	var anchors []Anchor
	if len(s.anchors) > 0 {
		anchors = make([]Anchor, len(s.anchors))
		copy(anchors, s.anchors)
	}
	s.anchorMu.RUnlock()

	return OffloadSegment{
		Slot:       s.slot,
		Generation: s.generation,
		Path:       s.dataPath,
		StartID:    s.startID,
		Count:      count,
		RecordSize: s.recordSize,
		ByteLen:    int64(count) * int64(s.recordSize),
		Anchors:    anchors,
	}
}
