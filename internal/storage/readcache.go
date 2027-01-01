package storage

import (
	"os"
)

const maxCachedReadHandles = 8

// readHandle is a cached read-only handle for one immutable segment's .log and
// optional .idx file. It is reference-counted so eviction/Close never closes a
// descriptor while a reader is still using it.
type readHandle struct {
	id            uint64
	logFile       *os.File
	idxFile       *os.File
	idxUsable     bool
	refs          int
	lastUsed      uint64
	closeWhenIdle bool
}

type readLease struct {
	h      *readHandle
	cached bool
}

func openReadHandle(dir string, id uint64) (*readHandle, error) {
	logFile, err := os.Open(segmentLogPath(dir, id))
	if err != nil {
		return nil, err
	}
	h := &readHandle{id: id, logFile: logFile}
	idxFile, err := os.Open(segmentIndexPath(dir, id))
	if err == nil {
		var header [IndexHeaderSize]byte
		if _, rerr := idxFile.ReadAt(header[:], 0); rerr == nil && decodeIndexHeader(header[:]) == nil {
			h.idxFile = idxFile
			h.idxUsable = true
		} else {
			_ = idxFile.Close()
		}
	}
	return h, nil
}

func closeReadHandle(h *readHandle) {
	if h == nil {
		return
	}
	if h.logFile != nil {
		_ = h.logFile.Close()
		h.logFile = nil
	}
	if h.idxFile != nil {
		_ = h.idxFile.Close()
		h.idxFile = nil
	}
}

// acquireSegmentReadLease returns a cached read handle for segment id, opening
// it on first use. At most maxCachedReadHandles descriptors stay cached per
// partition; when all cached handles are busy the caller receives a transient
// lease that is closed on release.
func (l *PartitionLog) acquireSegmentReadLease(id uint64) (*readLease, error) {
	l.readMu.Lock()
	l.readClock++
	clock := l.readClock
	if !l.readClosed && l.readHandles != nil {
		if h, ok := l.readHandles[id]; ok {
			h.refs++
			h.lastUsed = clock
			l.readMu.Unlock()
			return &readLease{h: h, cached: true}, nil
		}
		h, err := openReadHandle(l.dir, id)
		if err != nil {
			l.readMu.Unlock()
			return nil, err
		}
		if len(l.readHandles) < maxCachedReadHandles {
			h.refs = 1
			h.lastUsed = clock
			l.readHandles[id] = h
			l.readMu.Unlock()
			return &readLease{h: h, cached: true}, nil
		}
		var victimID uint64
		var victim *readHandle
		for vid, vh := range l.readHandles {
			if vh.refs != 0 {
				continue
			}
			if victim == nil || vh.lastUsed < victim.lastUsed {
				victimID = vid
				victim = vh
			}
		}
		if victim != nil {
			delete(l.readHandles, victimID)
			closeReadHandle(victim)
			h.refs = 1
			h.lastUsed = clock
			l.readHandles[id] = h
			l.readMu.Unlock()
			return &readLease{h: h, cached: true}, nil
		}
		l.readMu.Unlock()
		return &readLease{h: h, cached: false}, nil
	}
	l.readMu.Unlock()

	h, err := openReadHandle(l.dir, id)
	if err != nil {
		return nil, err
	}
	return &readLease{h: h, cached: false}, nil
}

func (l *PartitionLog) releaseSegmentReadLease(lease *readLease) {
	if lease == nil || lease.h == nil {
		return
	}
	if !lease.cached {
		closeReadHandle(lease.h)
		return
	}
	l.readMu.Lock()
	lease.h.refs--
	if lease.h.refs == 0 && lease.h.closeWhenIdle {
		closeReadHandle(lease.h)
	}
	l.readMu.Unlock()
}

// closeReadCache closes idle cached handles and marks the cache closed so any
// in-flight leases close their descriptors on release.
func (l *PartitionLog) closeReadCache() {
	l.readMu.Lock()
	l.readClosed = true
	for id, h := range l.readHandles {
		delete(l.readHandles, id)
		if h.refs == 0 {
			closeReadHandle(h)
		} else {
			h.closeWhenIdle = true
		}
	}
	l.readMu.Unlock()
}
