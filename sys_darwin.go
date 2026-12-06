//go:build darwin

package rangestore

import (
	"os"
	"syscall"
	"unsafe"
)

func directOpenFlags() int {
	return 0
}

func setFileNoCache(fd int) error {
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), uintptr(syscall.F_NOCACHE), 1)
	if errno != 0 {
		return errno
	}
	return nil
}

func preallocateFile(f *os.File, size int64) error {
	return f.Truncate(size)
}

func fdatasyncFile(f *os.File) error {
	return f.Sync()
}

func dropFileCache(_ int, _, _ int64) error {
	return nil
}

func msyncBytes(b []byte, sync bool) error {
	if len(b) == 0 {
		return nil
	}
	pageSize := os.Getpagesize()
	addr := uintptr(unsafe.Pointer(&b[0]))
	length := len(b)
	if rem := length % pageSize; rem != 0 {
		length += pageSize - rem
	}
	flags := uintptr(syscall.MS_ASYNC)
	if sync {
		flags = uintptr(syscall.MS_SYNC)
	}
	_, _, errno := syscall.Syscall(syscall.SYS_MSYNC, addr, uintptr(length), flags)
	if errno != 0 {
		return errno
	}
	return nil
}

func madviseDontNeed(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	_, _, errno := syscall.Syscall(
		syscall.SYS_MADVISE,
		uintptr(unsafe.Pointer(&b[0])),
		uintptr(len(b)),
		uintptr(syscall.MADV_DONTNEED),
	)
	if errno != 0 {
		return errno
	}
	return nil
}
