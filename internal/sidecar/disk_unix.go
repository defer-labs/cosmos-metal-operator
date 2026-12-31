//go:build unix

package sidecar

import (
	"fmt"
	"math"
	"math/bits"

	"golang.org/x/sys/unix"
)

// StatFS reads filesystem capacity statistics for path using unix.Statfs.
func StatFS(path string) (DiskUsage, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return DiskUsage{}, fmt.Errorf("statfs %s: %w", path, err)
	}
	if st.Bsize <= 0 {
		return DiskUsage{}, fmt.Errorf("statfs %s: invalid block size %d", path, st.Bsize)
	}
	blockSize := uint64(st.Bsize)

	totalBytes, err := mulUint64(st.Blocks, blockSize)
	if err != nil {
		return DiskUsage{}, fmt.Errorf("statfs %s total bytes: %w", path, err)
	}
	freeBytes, err := mulUint64(st.Bfree, blockSize)
	if err != nil {
		return DiskUsage{}, fmt.Errorf("statfs %s free bytes: %w", path, err)
	}
	availBytes, err := mulUint64(st.Bavail, blockSize)
	if err != nil {
		return DiskUsage{}, fmt.Errorf("statfs %s available bytes: %w", path, err)
	}

	var usedBytes uint64
	if totalBytes >= freeBytes {
		usedBytes = totalBytes - freeBytes
	}

	var usedPercent float64
	if totalBytes > 0 {
		usedPercent = math.Round((float64(usedBytes)/float64(totalBytes))*10000) / 100
	}

	return DiskUsage{
		Path:           path,
		TotalBytes:     totalBytes,
		UsedBytes:      usedBytes,
		FreeBytes:      freeBytes,
		AvailableBytes: availBytes,
		UsedPercent:    usedPercent,
	}, nil
}

func mulUint64(a, b uint64) (uint64, error) {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return 0, fmt.Errorf("uint64 multiplication overflow (%d * %d)", a, b)
	}
	return lo, nil
}
