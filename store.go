package rangestore

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Store manages a fixed-capacity ring of page-aligned segment files.
type Store struct {
	cfg      Config
	segments []*segment

	ringMu      sync.RWMutex
	active      *segment
	nextGen     uint64
	nextStartID uint64

	pressure atomic.Bool
	closed   atomic.Bool

	recordsAppended   atomic.Uint64
	bytesAppended     atomic.Uint64
	segmentsSealed    atomic.Uint64
	offloadsCompleted atomic.Uint64
	offloadErrors     atomic.Uint64

	offloadCh chan struct{}
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// Open initializes or recovers a Store from cfg.Dirs.
func Open(cfg Config) (*Store, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	for _, dir := range cfg.Dirs {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}

	segBytes := cfg.segmentBytes()
	segs := make([]*segment, cfg.RingSize)
	cleanup := func(upto int) {
		for i := 0; i < upto; i++ {
			if segs[i] != nil && segs[i].backend != nil {
				_ = segs[i].backend.Close()
			}
		}
	}

	for i := 0; i < cfg.RingSize; i++ {
		dir := cfg.Dirs[i%len(cfg.Dirs)]
		dataPath := filepath.Join(dir, fmt.Sprintf("seg-%03d.dat", i))
		metaPath := filepath.Join(dir, fmt.Sprintf("seg-%03d.meta.json", i))
		b, err := openBackend(cfg.Backend, dataPath, segBytes, cfg.RecordSize, cfg.SlabBytes, cfg.NumSlabs)
		if err != nil {
			cleanup(i)
			return nil, err
		}
		seg := newSegment(i, dataPath, metaPath, cfg, b)
		loaded, err := seg.loadManifest()
		if err != nil {
			_ = b.Close()
			cleanup(i)
			return nil, err
		}
		if loaded && seg.state == StateOffloading {
			// Demote interrupted offload back to sealed so it is retried.
			seg.state = StateSealed
			if err := seg.saveManifest(); err != nil {
				_ = b.Close()
				cleanup(i)
				return nil, err
			}
		}
		segs[i] = seg
	}

	s := &Store{
		cfg:       cfg,
		segments:  segs,
		offloadCh: make(chan struct{}, 1),
	}

	var activeSeg *segment
	var maxGen uint64
	var maxEndID uint64
	hasSealed := false

	for _, seg := range segs {
		if seg.state == StateClean {
			continue
		}
		if seg.generation > maxGen {
			maxGen = seg.generation
		}
		endID := seg.startID + seg.committed.Load()
		if endID > maxEndID {
			maxEndID = endID
		}
		if seg.state == StateActive {
			if seg.committed.Load() >= seg.capacity {
				seg.state = StateSealed
				if err := seg.saveManifest(); err != nil {
					cleanup(len(segs))
					return nil, err
				}
				hasSealed = true
			} else if activeSeg == nil || seg.generation > activeSeg.generation {
				if activeSeg != nil {
					activeSeg.state = StateSealed
					if err := activeSeg.saveManifest(); err != nil {
						cleanup(len(segs))
						return nil, err
					}
					hasSealed = true
				}
				activeSeg = seg
			} else {
				seg.state = StateSealed
				if err := seg.saveManifest(); err != nil {
					cleanup(len(segs))
					return nil, err
				}
				hasSealed = true
			}
		} else if seg.state == StateSealed {
			hasSealed = true
		}
	}

	s.nextGen = maxGen
	s.nextStartID = maxEndID

	if activeSeg != nil {
		activeSeg.backend.ResumeAt(activeSeg.committed.Load())
	} else {
		if clean := s.findCleanSlotLocked(0); clean != nil {
			s.nextGen++
			clean.resetForActive(s.nextStartID, s.nextGen)
			if err := clean.saveManifest(); err != nil {
				cleanup(len(segs))
				return nil, err
			}
			activeSeg = clean
		} else {
			s.pressure.Store(true)
		}
	}
	s.active = activeSeg

	if cfg.Offloader != nil {
		ctx, cancel := context.WithCancel(context.Background())
		s.cancel = cancel
		s.wg.Add(1)
		go s.offloadLoop(ctx)
		if hasSealed {
			s.signalOffload()
		}
	}

	return s, nil
}

// Append writes one RecordSize payload without a timestamp and returns its numeric ID.
func (s *Store) Append(payload []byte) (uint64, error) {
	return s.AppendAt(payload, 0)
}

// AppendAt writes one RecordSize payload with an optional timestamp (Unix nanos) and returns its numeric ID.
func (s *Store) AppendAt(payload []byte, tsUnixNano int64) (uint64, error) {
	if len(payload) != s.cfg.RecordSize {
		return 0, ErrInvalidRecordSize
	}

	for {
		s.ringMu.RLock()
		if s.closed.Load() {
			s.ringMu.RUnlock()
			return 0, ErrClosed
		}
		seg := s.active
		if seg == nil {
			s.ringMu.RUnlock()
			if err := s.rotate(nil); err != nil {
				return 0, err
			}
			continue
		}
		slot := seg.reserved.Add(1) - 1
		if slot < seg.capacity {
			if err := seg.backend.WriteAtSlot(slot, payload); err != nil {
				s.ringMu.RUnlock()
				return 0, err
			}
			seg.recordTimestamp(slot, tsUnixNano)
			seg.markCommitted(slot)
			s.recordsAppended.Add(1)
			s.bytesAppended.Add(uint64(s.cfg.RecordSize))
			id := seg.startID + slot
			s.ringMu.RUnlock()
			return id, nil
		}
		s.ringMu.RUnlock()

		if err := s.rotate(seg); err != nil {
			return 0, err
		}
	}
}

func (s *Store) rotate(expectedActive *segment) error {
	s.ringMu.Lock()
	defer s.ringMu.Unlock()

	if s.closed.Load() {
		return ErrClosed
	}
	if s.active != expectedActive {
		return nil
	}

	startSlot := 0
	if s.active != nil {
		fullSeg := s.active
		startSlot = (fullSeg.slot + 1) % len(s.segments)
		if err := fullSeg.backend.Seal(s.cfg.SyncOnSeal); err != nil {
			return err
		}
		fullSeg.state = StateSealed
		fullSeg.committed.Store(fullSeg.capacity)
		s.nextStartID = fullSeg.startID + fullSeg.capacity
		if err := fullSeg.saveManifest(); err != nil {
			return err
		}
		s.segmentsSealed.Add(1)
		s.active = nil
		s.signalOffload()
	}

	nextSeg := s.findCleanSlotLocked(startSlot)
	if nextSeg == nil && s.cfg.Offloader == nil && !s.cfg.RejectWhenFull {
		oldest := s.findOldestSealedLocked()
		if oldest != nil {
			if s.cfg.DropCacheOnClean {
				_ = oldest.backend.DropCache()
			}
			if err := oldest.backend.Reset(); err != nil {
				return err
			}
			oldest.resetToClean()
			nextSeg = oldest
		}
	}

	if nextSeg == nil {
		s.pressure.Store(true)
		s.signalOffload()
		return ErrRingFull
	}

	s.nextGen++
	nextSeg.resetForActive(s.nextStartID, s.nextGen)
	if err := nextSeg.saveManifest(); err != nil {
		return err
	}
	s.active = nextSeg
	s.pressure.Store(false)
	return nil
}

func (s *Store) findCleanSlotLocked(start int) *segment {
	n := len(s.segments)
	for i := 0; i < n; i++ {
		seg := s.segments[(start+i)%n]
		if seg.state == StateClean {
			return seg
		}
	}
	return nil
}

func (s *Store) findOldestSealedLocked() *segment {
	var oldest *segment
	for _, seg := range s.segments {
		if seg.state != StateSealed {
			continue
		}
		if oldest == nil || seg.generation < oldest.generation {
			oldest = seg
		}
	}
	return oldest
}

func (s *Store) signalOffload() {
	if s.cfg.Offloader == nil {
		return
	}
	select {
	case s.offloadCh <- struct{}{}:
	default:
	}
}

func (s *Store) offloadLoop(ctx context.Context) {
	defer s.wg.Done()
	for {
		seg := s.claimNextSealed()
		if seg == nil {
			select {
			case <-ctx.Done():
				return
			case <-s.offloadCh:
				continue
			}
		}

		desc := seg.offloadDescriptor()
		err := s.cfg.Offloader.Offload(ctx, desc)
		if err != nil {
			if ctx.Err() != nil {
				s.revertOffload(seg)
				return
			}
			s.revertOffload(seg)
			s.offloadErrors.Add(1)
			timer := time.NewTimer(s.cfg.OffloadRetryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}

		if err := s.completeOffload(seg); err != nil {
			s.offloadErrors.Add(1)
		}
	}
}

func (s *Store) claimNextSealed() *segment {
	s.ringMu.Lock()
	defer s.ringMu.Unlock()
	if s.closed.Load() {
		return nil
	}
	seg := s.findOldestSealedLocked()
	if seg == nil {
		return nil
	}
	seg.state = StateOffloading
	_ = seg.saveManifest()
	return seg
}

func (s *Store) revertOffload(seg *segment) {
	s.ringMu.Lock()
	if seg.state == StateOffloading {
		seg.state = StateSealed
		_ = seg.saveManifest()
	}
	s.ringMu.Unlock()
}

func (s *Store) completeOffload(seg *segment) error {
	if s.cfg.DropCacheOnClean {
		_ = seg.backend.DropCache()
	}
	if err := seg.backend.Reset(); err != nil {
		s.revertOffload(seg)
		return err
	}

	s.ringMu.Lock()
	defer s.ringMu.Unlock()

	seg.resetToClean()
	if err := seg.saveManifest(); err != nil {
		return err
	}
	s.offloadsCompleted.Add(1)
	if s.active != nil || s.findCleanSlotLocked(0) != nil {
		s.pressure.Store(false)
	}
	return nil
}

// ReadRange reads records in the half-open range [fromID, toID) into dst.
// Returns the number of records copied.
func (s *Store) ReadRange(fromID, toID uint64, dst []byte) (int, error) {
	if fromID > toID {
		return 0, ErrInvalidRange
	}
	if fromID == toID {
		return 0, nil
	}
	recSize := s.cfg.RecordSize
	if len(dst) < recSize {
		return 0, ErrBufferTooSmall
	}

	s.ringMu.RLock()
	defer s.ringMu.RUnlock()

	if s.closed.Load() {
		return 0, ErrClosed
	}

	oldestID := s.oldestIDLocked()
	nextID := s.nextIDLocked()

	if fromID < oldestID {
		return 0, ErrNotLocal
	}
	if toID > nextID {
		return 0, ErrOutOfRange
	}

	maxRecs := uint64(len(dst) / recSize)
	want := toID - fromID
	if want > maxRecs {
		want = maxRecs
	}

	var stackSegs [16]*segment
	segs := s.orderedReadableSegmentsLocked(stackSegs[:0])

	var readTotal uint64
	curID := fromID
	endTarget := fromID + want

	for _, seg := range segs {
		if curID >= endTarget {
			break
		}
		segCount := seg.committed.Load()
		if segCount == 0 {
			continue
		}
		segStart := seg.startID
		segEnd := segStart + segCount
		if curID >= segEnd || endTarget <= segStart {
			continue
		}
		if curID < segStart {
			return 0, ErrNotLocal
		}
		takeEnd := endTarget
		if takeEnd > segEnd {
			takeEnd = segEnd
		}
		take := takeEnd - curID
		startSlot := curID - segStart
		dstOff := int(readTotal) * recSize
		if err := seg.backend.ReadSlots(startSlot, take, dst[dstOff:dstOff+int(take)*recSize]); err != nil {
			return int(readTotal), err
		}
		readTotal += take
		curID += take
	}

	if curID < endTarget {
		return int(readTotal), ErrNotLocal
	}
	return int(readTotal), nil
}

// ResolveTimeRange maps [tStart, tEnd] (Unix nanos) to conservative numeric bounds [fromID, toID).
func (s *Store) ResolveTimeRange(tStart, tEnd int64) (uint64, uint64, error) {
	if tStart > tEnd {
		return 0, 0, ErrInvalidRange
	}

	s.ringMu.RLock()
	defer s.ringMu.RUnlock()

	if s.closed.Load() {
		return 0, 0, ErrClosed
	}

	var stackSegs [16]*segment
	segs := s.orderedReadableSegmentsLocked(stackSegs[:0])
	if len(segs) == 0 {
		return 0, 0, ErrNotLocal
	}

	hasAnyTS := false
	oldestTS := int64(math.MaxInt64)
	for _, seg := range segs {
		if !seg.hasTS.Load() {
			continue
		}
		hasAnyTS = true
		if minT := seg.minTS.Load(); minT < oldestTS {
			oldestTS = minT
		}
	}
	if !hasAnyTS {
		return 0, 0, ErrNotLocal
	}
	if tEnd < oldestTS {
		return 0, 0, ErrNotLocal
	}
	if segs[0].startID > 0 && tStart < oldestTS {
		return 0, 0, ErrNotLocal
	}

	var fromID uint64
	var toID uint64
	found := false

	for _, seg := range segs {
		if !seg.hasTS.Load() {
			continue
		}
		committed := seg.committed.Load()
		if committed == 0 {
			continue
		}
		if seg.maxTS.Load() < tStart || seg.minTS.Load() > tEnd {
			continue
		}

		segEnd := seg.startID + committed
		segFrom := seg.startID
		segTo := segEnd

		seg.anchorMu.RLock()
		anchors := seg.anchors
		if len(anchors) > 0 {
			// Find first anchor with Timestamp > tStart; step back one for conservative lower bound.
			idx := sort.Search(len(anchors), func(i int) bool {
				return anchors[i].Timestamp > tStart
			})
			if idx > 0 {
				segFrom = anchors[idx-1].ID
			}
			// Find first anchor with Timestamp > tEnd for conservative upper bound.
			endIdx := sort.Search(len(anchors), func(i int) bool {
				return anchors[i].Timestamp > tEnd
			})
			if endIdx < len(anchors) {
				segTo = anchors[endIdx].ID
			}
		}
		seg.anchorMu.RUnlock()

		if segFrom >= segTo {
			continue
		}
		if !found {
			fromID = segFrom
			toID = segTo
			found = true
		} else {
			if segFrom < fromID {
				fromID = segFrom
			}
			if segTo > toID {
				toID = segTo
			}
		}
	}

	if !found {
		nextID := s.nextIDLocked()
		return nextID, nextID, nil
	}
	return fromID, toID, nil
}

func (s *Store) orderedReadableSegmentsLocked(dst []*segment) []*segment {
	for _, seg := range s.segments {
		if seg.state == StateClean {
			continue
		}
		if seg.committed.Load() == 0 {
			continue
		}
		dst = append(dst, seg)
	}
	// Insertion sort by startID ascending (zero allocs for RingSize <= 16).
	for i := 1; i < len(dst); i++ {
		cur := dst[i]
		j := i - 1
		for j >= 0 && dst[j].startID > cur.startID {
			dst[j+1] = dst[j]
			j--
		}
		dst[j+1] = cur
	}
	return dst
}

func (s *Store) oldestIDLocked() uint64 {
	var oldest uint64
	found := false
	for _, seg := range s.segments {
		if seg.state == StateClean {
			continue
		}
		if !found || seg.startID < oldest {
			oldest = seg.startID
			found = true
		}
	}
	if !found {
		return s.nextStartID
	}
	return oldest
}

func (s *Store) nextIDLocked() uint64 {
	if s.active != nil {
		return s.active.startID + s.active.committed.Load()
	}
	return s.nextStartID
}

func (s *Store) oldestTimestampLocked() int64 {
	var oldest int64
	found := false
	for _, seg := range s.segments {
		if seg.state == StateClean || !seg.hasTS.Load() {
			continue
		}
		ts := seg.minTS.Load()
		if !found || ts < oldest {
			oldest = ts
			found = true
		}
	}
	if !found {
		return 0
	}
	return oldest
}

// OldestID returns the lowest record ID currently held in local ring segments.
func (s *Store) OldestID() uint64 {
	s.ringMu.RLock()
	defer s.ringMu.RUnlock()
	return s.oldestIDLocked()
}

// NextID returns the next record ID to be committed (exclusive upper bound of local records).
func (s *Store) NextID() uint64 {
	s.ringMu.RLock()
	defer s.ringMu.RUnlock()
	return s.nextIDLocked()
}

// OldestTimestamp returns the oldest timestamp among local segments, or 0 if no timestamps exist.
func (s *Store) OldestTimestamp() int64 {
	s.ringMu.RLock()
	defer s.ringMu.RUnlock()
	return s.oldestTimestampLocked()
}

// Stats returns a point-in-time snapshot of ring state and counters.
func (s *Store) Stats() Stats {
	s.ringMu.RLock()
	defer s.ringMu.RUnlock()

	st := Stats{
		ActiveSlot:        -1,
		Pressure:          s.pressure.Load(),
		OldestID:          s.oldestIDLocked(),
		NextID:            s.nextIDLocked(),
		OldestTimestamp:   s.oldestTimestampLocked(),
		RecordsAppended:   s.recordsAppended.Load(),
		BytesAppended:     s.bytesAppended.Load(),
		SegmentsSealed:    s.segmentsSealed.Load(),
		OffloadsCompleted: s.offloadsCompleted.Load(),
		OffloadErrors:     s.offloadErrors.Load(),
	}
	if s.active != nil {
		st.ActiveSlot = s.active.slot
	}
	for _, seg := range s.segments {
		switch seg.state {
		case StateClean:
			st.CleanCount++
		case StateSealed:
			st.SealedCount++
		case StateOffloading:
			st.OffloadingCount++
		}
	}
	return st
}

// Sync flushes buffered writes in the active segment and persists its manifest.
func (s *Store) Sync() error {
	s.ringMu.Lock()
	defer s.ringMu.Unlock()

	if s.closed.Load() {
		return ErrClosed
	}
	if s.active == nil {
		return nil
	}
	if err := s.active.backend.Sync(); err != nil {
		return err
	}
	return s.active.saveManifest()
}

// Close flushes active data, stops background offloading, and closes all segment backends.
func (s *Store) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	if s.cancel != nil {
		s.cancel()
		s.wg.Wait()
	}

	s.ringMu.Lock()
	defer s.ringMu.Unlock()

	var firstErr error
	if s.active != nil {
		if err := s.active.backend.Sync(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := s.active.saveManifest(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, seg := range s.segments {
		if seg.state == StateOffloading {
			seg.state = StateSealed
			if err := seg.saveManifest(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if err := seg.backend.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
