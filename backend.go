package rangestore

import (
	"errors"
	"os"
	"sync"
	"syscall"
	"unsafe"
)

type ioBackend interface {
	WriteAtSlot(slot uint64, payload []byte) error
	ReadAtSlot(slot uint64, dst []byte) error
	ReadSlots(startSlot uint64, count uint64, dst []byte) error
	ResumeAt(committed uint64)
	Sync() error
	Seal(syncDisk bool) error
	DropCache() error
	Reset() error
	Close() error
}

func openBackend(kind BackendKind, path string, segBytes int64, recSize, slabBytes, numSlabs int) (ioBackend, error) {
	switch kind {
	case BackendMmap:
		return openMmapBackend(path, segBytes, recSize)
	case BackendPwriteBatched:
		return openSlabBackend(path, segBytes, recSize, slabBytes, numSlabs, false)
	case BackendDirect:
		return openSlabBackend(path, segBytes, recSize, slabBytes, numSlabs, true)
	default:
		return nil, ErrInvalidConfig
	}
}

func pageAlignSize() int {
	ps := os.Getpagesize()
	if ps < 4096 {
		return 4096
	}
	return ps
}

// alignedAlloc allocates a byte slice of length size whose base address is aligned to pageAlignSize().
func alignedAlloc(size int) []byte {
	align := pageAlignSize()
	raw := make([]byte, size+align)
	addr := uintptr(unsafe.Pointer(&raw[0]))
	rem := int(addr & uintptr(align-1))
	offset := 0
	if rem != 0 {
		offset = align - rem
	}
	return raw[offset : offset+size]
}

func isAlignedSlice(b []byte, align int) bool {
	if len(b) == 0 {
		return true
	}
	return uintptr(unsafe.Pointer(&b[0]))&uintptr(align-1) == 0 && len(b)%align == 0
}

func ensureSegmentFile(path string, segBytes int64, flags int, noCache bool) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|flags, 0o644)
	if err != nil {
		return nil, err
	}
	if noCache {
		if err := setFileNoCache(int(f.Fd())); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if info.Size() != segBytes {
		if err := preallocateFile(f, segBytes); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	return f, nil
}

// mmapBackend maps the entire fixed-size segment file into virtual memory.
type mmapBackend struct {
	file    *os.File
	data    []byte
	recSize int
}

func openMmapBackend(path string, segBytes int64, recSize int) (*mmapBackend, error) {
	f, err := ensureSegmentFile(path, segBytes, 0, false)
	if err != nil {
		return nil, err
	}
	data, err := syscall.Mmap(int(f.Fd()), 0, int(segBytes), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &mmapBackend{
		file:    f,
		data:    data,
		recSize: recSize,
	}, nil
}

func (m *mmapBackend) WriteAtSlot(slot uint64, payload []byte) error {
	off := int(slot) * m.recSize
	copy(m.data[off:off+m.recSize], payload)
	return nil
}

func (m *mmapBackend) ReadAtSlot(slot uint64, dst []byte) error {
	off := int(slot) * m.recSize
	copy(dst, m.data[off:off+m.recSize])
	return nil
}

func (m *mmapBackend) ReadSlots(startSlot uint64, count uint64, dst []byte) error {
	off := int(startSlot) * m.recSize
	n := int(count) * m.recSize
	copy(dst[:n], m.data[off:off+n])
	return nil
}

func (m *mmapBackend) ResumeAt(_ uint64) {}

func (m *mmapBackend) Sync() error {
	return msyncBytes(m.data, true)
}

func (m *mmapBackend) Seal(syncDisk bool) error {
	return msyncBytes(m.data, syncDisk)
}

func (m *mmapBackend) DropCache() error {
	return madviseDontNeed(m.data)
}

func (m *mmapBackend) Reset() error {
	return nil
}

func (m *mmapBackend) Close() error {
	var err1, err2 error
	if m.data != nil {
		err1 = syscall.Munmap(m.data)
		m.data = nil
	}
	if m.file != nil {
		err2 = m.file.Close()
		m.file = nil
	}
	if err1 != nil {
		return err1
	}
	return err2
}

// slabBackend batches writes into page-aligned slabs flushed via pwrite(2).
type slabState uint8

const (
	slabEmpty slabState = iota
	slabFilling
	slabFlushing
)

type slab struct {
	buf         []byte
	slotWritten []bool
	baseSlot    uint64
	state       slabState
	inFlight    uint64
	written     uint64
	readers     uint64
}

type slabBackend struct {
	file        *os.File
	fd          int
	direct      bool
	align       int
	recSize     int
	segBytes    int64
	slabBytes   int
	slabSlots   uint64
	slabs       []slab
	mu          sync.Mutex
	cond        *sync.Cond
	syncMu      sync.Mutex
	readMu      sync.Mutex
	readScratch []byte
}

func openSlabBackend(path string, segBytes int64, recSize, slabBytes, numSlabs int, direct bool) (*slabBackend, error) {
	openFlags := 0
	if direct {
		openFlags = directOpenFlags()
	}
	f, err := ensureSegmentFile(path, segBytes, openFlags, direct)
	if err != nil {
		return nil, err
	}
	slabSlots := slabBytes / recSize
	slabs := make([]slab, numSlabs)
	for i := range slabs {
		slabs[i].buf = alignedAlloc(slabBytes)
		slabs[i].slotWritten = make([]bool, slabSlots)
	}
	b := &slabBackend{
		file:        f,
		fd:          int(f.Fd()),
		direct:      direct,
		align:       pageAlignSize(),
		recSize:     recSize,
		segBytes:    segBytes,
		slabBytes:   slabBytes,
		slabSlots:   uint64(slabSlots),
		slabs:       slabs,
		readScratch: alignedAlloc(slabBytes),
	}
	b.cond = sync.NewCond(&b.mu)
	return b, nil
}

func (b *slabBackend) ResumeAt(committed uint64) {
	rem := committed % b.slabSlots
	if rem == 0 {
		return
	}
	slabStart := (committed / b.slabSlots) * b.slabSlots
	slabIdx := (committed / b.slabSlots) % uint64(len(b.slabs))
	b.mu.Lock()
	s := &b.slabs[slabIdx]
	s.state = slabFilling
	s.baseSlot = slabStart
	s.written = rem
	clear(s.slotWritten)
	b.mu.Unlock()
}

func (b *slabBackend) WriteAtSlot(slot uint64, payload []byte) error {
	slabIdx := (slot / b.slabSlots) % uint64(len(b.slabs))
	slabStart := (slot / b.slabSlots) * b.slabSlots

	b.mu.Lock()
	s := &b.slabs[slabIdx]
	for s.state == slabFlushing || s.readers > 0 || (s.state == slabFilling && s.baseSlot != slabStart) {
		b.cond.Wait()
	}
	if s.state == slabEmpty {
		s.baseSlot = slabStart
		s.state = slabFilling
		s.written = 0
		clear(s.slotWritten)
	}
	s.inFlight++
	relSlot := slot - s.baseSlot
	buf := s.buf
	b.mu.Unlock()

	off := int(relSlot) * b.recSize
	copy(buf[off:off+b.recSize], payload)

	b.mu.Lock()
	s.inFlight--
	s.slotWritten[relSlot] = true
	s.written++
	shouldFlush := s.written == b.slabSlots && s.inFlight == 0
	if shouldFlush {
		s.state = slabFlushing
	}
	b.mu.Unlock()

	if !shouldFlush {
		return nil
	}

	err := b.flushSlabRuns(s)

	b.mu.Lock()
	s.state = slabEmpty
	s.written = 0
	clear(s.slotWritten)
	b.cond.Broadcast()
	b.mu.Unlock()
	return err
}

func (b *slabBackend) flushSlabRuns(s *slab) error {
	n := int(b.slabSlots)
	i := 0
	for i < n {
		for i < n && !s.slotWritten[i] {
			i++
		}
		if i >= n {
			break
		}
		start := i
		for i < n && s.slotWritten[i] {
			i++
		}
		bufOff := start * b.recSize
		bufEnd := i * b.recSize
		fileOff := int64(s.baseSlot+uint64(start)) * int64(b.recSize)
		if err := pwriteAll(b.fd, s.buf[bufOff:bufEnd], fileOff); err != nil {
			return err
		}
	}
	return nil
}

func (b *slabBackend) ReadAtSlot(slot uint64, dst []byte) error {
	return b.ReadSlots(slot, 1, dst)
}

func (b *slabBackend) ReadSlots(startSlot uint64, count uint64, dst []byte) error {
	var pos uint64
	for pos < count {
		curSlot := startSlot + pos
		slabStart := (curSlot / b.slabSlots) * b.slabSlots
		slabIdx := (curSlot / b.slabSlots) % uint64(len(b.slabs))
		relStart := curSlot - slabStart

		b.mu.Lock()
		s := &b.slabs[slabIdx]
		if s.state != slabEmpty && s.baseSlot == slabStart {
			if s.slotWritten[relStart] {
				avail := uint64(1)
				for relStart+avail < b.slabSlots && pos+avail < count && s.slotWritten[relStart+avail] {
					avail++
				}
				s.readers++
				buf := s.buf
				b.mu.Unlock()

				relOff := int(relStart) * b.recSize
				n := int(avail) * b.recSize
				dstOff := int(pos) * b.recSize
				copy(dst[dstOff:dstOff+n], buf[relOff:relOff+n])

				b.mu.Lock()
				s.readers--
				if s.readers == 0 {
					b.cond.Broadcast()
				}
				b.mu.Unlock()
				pos += avail
				continue
			}
			// Unwritten prefix/gap in active slab (e.g. pre-crash slots on disk).
			diskRun := uint64(1)
			for relStart+diskRun < b.slabSlots && pos+diskRun < count && !s.slotWritten[relStart+diskRun] {
				diskRun++
			}
			b.mu.Unlock()

			n := int(diskRun) * b.recSize
			dstOff := int(pos) * b.recSize
			fileOff := int64(curSlot) * int64(b.recSize)
			if err := b.readDisk(dst[dstOff:dstOff+n], fileOff); err != nil {
				return err
			}
			pos += diskRun
			continue
		}
		b.mu.Unlock()

		// Read contiguous run up to the next slab boundary from disk.
		remInSlab := slabStart + b.slabSlots - curSlot
		take := count - pos
		if take > remInSlab {
			take = remInSlab
		}
		n := int(take) * b.recSize
		dstOff := int(pos) * b.recSize
		fileOff := int64(curSlot) * int64(b.recSize)
		if err := b.readDisk(dst[dstOff:dstOff+n], fileOff); err != nil {
			return err
		}
		pos += take
	}
	return nil
}

func (b *slabBackend) readDisk(dst []byte, offset int64) error {
	if !b.direct || isAlignedSlice(dst, b.align) {
		return preadAll(b.fd, dst, offset)
	}
	b.readMu.Lock()
	defer b.readMu.Unlock()
	done := 0
	for done < len(dst) {
		chunk := len(dst) - done
		if chunk > len(b.readScratch) {
			chunk = len(b.readScratch)
		}
		if err := preadAll(b.fd, b.readScratch[:chunk], offset+int64(done)); err != nil {
			return err
		}
		copy(dst[done:done+chunk], b.readScratch[:chunk])
		done += chunk
	}
	return nil
}

func (b *slabBackend) flushPending(clearAfter bool) error {
	b.syncMu.Lock()
	defer b.syncMu.Unlock()

	for i := range b.slabs {
		s := &b.slabs[i]
		b.mu.Lock()
		for s.state == slabFlushing || s.inFlight > 0 || (clearAfter && s.readers > 0) {
			b.cond.Wait()
		}
		if s.state != slabFilling || s.written == 0 {
			if clearAfter && s.state == slabFilling {
				s.state = slabEmpty
				s.written = 0
				clear(s.slotWritten)
				b.cond.Broadcast()
			}
			b.mu.Unlock()
			continue
		}
		s.state = slabFlushing
		b.mu.Unlock()

		err := b.flushSlabRuns(s)

		b.mu.Lock()
		if clearAfter {
			s.state = slabEmpty
			s.written = 0
			clear(s.slotWritten)
		} else {
			s.state = slabFilling
		}
		b.cond.Broadcast()
		b.mu.Unlock()

		if err != nil {
			return err
		}
	}
	return nil
}

func (b *slabBackend) Sync() error {
	if err := b.flushPending(false); err != nil {
		return err
	}
	return fdatasyncFile(b.file)
}

func (b *slabBackend) Seal(syncDisk bool) error {
	if err := b.flushPending(true); err != nil {
		return err
	}
	if syncDisk {
		return fdatasyncFile(b.file)
	}
	return nil
}

func (b *slabBackend) DropCache() error {
	if b.direct {
		return nil
	}
	return dropFileCache(b.fd, 0, b.segBytes)
}

func (b *slabBackend) Reset() error {
	b.syncMu.Lock()
	defer b.syncMu.Unlock()

	b.mu.Lock()
	for i := range b.slabs {
		s := &b.slabs[i]
		for s.state == slabFlushing || s.inFlight > 0 || s.readers > 0 {
			b.cond.Wait()
		}
		s.state = slabEmpty
		s.baseSlot = 0
		s.written = 0
		clear(s.slotWritten)
	}
	b.cond.Broadcast()
	b.mu.Unlock()
	return nil
}

func (b *slabBackend) Close() error {
	err1 := b.Seal(false)
	var err2 error
	if b.file != nil {
		err2 = b.file.Close()
		b.file = nil
	}
	if err1 != nil {
		return err1
	}
	return err2
}

func pwriteAll(fd int, buf []byte, offset int64) error {
	written := 0
	for written < len(buf) {
		n, err := syscall.Pwrite(fd, buf[written:], offset+int64(written))
		if n > 0 {
			written += n
		}
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			return err
		}
		if n == 0 {
			return syscall.EIO
		}
	}
	return nil
}

func preadAll(fd int, buf []byte, offset int64) error {
	read := 0
	for read < len(buf) {
		n, err := syscall.Pread(fd, buf[read:], offset+int64(read))
		if n > 0 {
			read += n
		}
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			return err
		}
		if n == 0 {
			return syscall.EIO
		}
	}
	return nil
}
