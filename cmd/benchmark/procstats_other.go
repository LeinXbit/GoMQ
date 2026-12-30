//go:build !windows

package main

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"
)

type procSnapshot struct {
	CPUUserSeconds   float64
	CPUSystemSeconds float64
	RSSBytes         uint64
	DiskWriteBytes   uint64
	DiskWriteOps     uint64
}

func takeProcSnapshot() procSnapshot {
	var snap procSnapshot
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	snap.RSSBytes = ms.Sys

	if data, err := os.ReadFile("/proc/self/stat"); err == nil {
		s := string(data)
		if idx := strings.LastIndex(s, ")"); idx >= 0 {
			fields := strings.Fields(s[idx+1:])
			// After comm: index 0 is state (field 3). utime=field 14 (idx 11),
			// stime=field 15 (idx 12), rss=field 24 (idx 21).
			if len(fields) > 21 {
				utime, _ := strconv.ParseUint(fields[11], 10, 64)
				stime, _ := strconv.ParseUint(fields[12], 10, 64)
				rssPages, _ := strconv.ParseUint(fields[21], 10, 64)
				// USER_HZ is effectively 100 on Linux.
				snap.CPUUserSeconds = float64(utime) / 100
				snap.CPUSystemSeconds = float64(stime) / 100
				snap.RSSBytes = rssPages * uint64(os.Getpagesize())
			}
		}
	}

	if f, err := os.Open("/proc/self/io"); err == nil {
		defer func() { _ = f.Close() }()
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case strings.HasPrefix(line, "write_bytes:"):
				snap.DiskWriteBytes, _ = strconv.ParseUint(strings.TrimSpace(strings.TrimPrefix(line, "write_bytes:")), 10, 64)
			case strings.HasPrefix(line, "syscw:"):
				snap.DiskWriteOps, _ = strconv.ParseUint(strings.TrimSpace(strings.TrimPrefix(line, "syscw:")), 10, 64)
			}
		}
	}
	return snap
}
