//go:build !linux && !darwin

package rangestore

import "os"

func directOpenFlags() int {
	return 0
}

func setFileNoCache(_ int) error {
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

func msyncBytes(_ []byte, _ bool) error {
	return nil
}

func madviseDontNeed(_ []byte) error {
	return nil
}
