//go:build linux

package rangestore

import (
	"errors"
	"os"
	"syscall"
	"unsafe"
)

const posixFadvDontNeed = 4

func directOpenFlags() int {
	return syscall.O_DIRECT
}

func setFileNoCache(_ int) error {
	return nil
}

func preallocateFile(f *os.File, size int64) error {
	err := syscall.Fallocate(int(f.Fd()), 0, 0, size)
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EINVAL) {
		return f.Truncate(size)
	}
	return err
}

func fdatasyncFile(f *os.File) error {
	return syscall.Fdatasync(int(f.Fd()))
}

func dropFileCache(fd int, offset, length int64) error {
	_, _, errno := syscall.Syscall6(
		syscall.SYS_FADVISE64,
		uintptr(fd),
		uintptr(offset),
		uintptr(length),
		posixFadvDontNeed,
		0,
		0,
	)
	if errno != 0 {
		return errno
	}
	return nil
}

func msyncBytes(b []byte, sync bool) error {
	if len(b) == 0 {
		return nil
	}
	flags := uintptr(syscall.MS_ASYNC)
	if sync {
		flags = uintptr(syscall.MS_SYNC)
	}
	_, _, errno := syscall.Syscall(
		syscall.SYS_MSYNC,
		uintptr(unsafe.Pointer(&b[0])),
		uintptr(len(b)),
		flags,
	)
	if errno != 0 {
		return errno
	}
	return nil
}

func madviseDontNeed(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return syscall.Madvise(b, syscall.MADV_DONTNEED)
}
