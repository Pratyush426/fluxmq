// Package storage — partition log: manages multiple segments, rolling, and lookups.
package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	defaultMaxSegmentBytes = 1 * 1024 * 1024 * 1024 // 1 GiB
	defaultIndexEveryBytes = 4096                    // sparse index every 4 KiB
)

// Log manages an ordered list of segments for one partition.
// Writes always go to the active (last) segment.
// Reads binary-search the segment list, then linear-scan within the segment.
type Log struct {
	mu       sync.RWMutex
	dir      string      // directory containing all segment files
	segments []*Segment  // ordered by baseOffset, ascending
	active   *Segment    // segments[len-1] — the writable tail
	maxBytes int64       // roll segment when it exceeds this
	idxEvery int64       // sparse index interval in bytes
}

// OpenLog opens or creates the partition log in dir.
// All existing segments are loaded; a new segment is created if none exist.
func OpenLog(dir string, maxBytes, idxEvery int64) (*Log, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("log: mkdir %s: %w", dir, err)
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxSegmentBytes
	}
	if idxEvery <= 0 {
		idxEvery = defaultIndexEveryBytes
	}

	l := &Log{dir: dir, maxBytes: maxBytes, idxEvery: idxEvery}
	if err := l.loadSegments(); err != nil {
		return nil, err
	}
	if len(l.segments) == 0 {
		// Brand new partition — create segment starting at offset 0.
		if err := l.createSegment(0); err != nil {
			return nil, err
		}
	}
	l.active = l.segments[len(l.segments)-1]
	return l, nil
}

// loadSegments discovers all .log files in dir and opens them.
func (l *Log) loadSegments() error {
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return fmt.Errorf("log: readdir %s: %w", l.dir, err)
	}

	var baseOffsets []uint64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		stem := strings.TrimSuffix(e.Name(), ".log")
		off, err := strconv.ParseUint(stem, 10, 64)
		if err != nil {
			continue // ignore unexpected files
		}
		baseOffsets = append(baseOffsets, off)
	}
	sort.Slice(baseOffsets, func(i, j int) bool { return baseOffsets[i] < baseOffsets[j] })

	for _, off := range baseOffsets {
		seg, err := l.openSegment(off)
		if err != nil {
			return fmt.Errorf("log: open segment %d: %w", off, err)
		}
		l.segments = append(l.segments, seg)
	}
	return nil
}

func (l *Log) segmentPaths(baseOffset uint64) (logPath, indexPath string) {
	name := fmt.Sprintf("%020d", baseOffset)
	return filepath.Join(l.dir, name+".log"),
		filepath.Join(l.dir, name+".index")
}

func (l *Log) openSegment(baseOffset uint64) (*Segment, error) {
	lp, ip := l.segmentPaths(baseOffset)
	return OpenSegment(lp, ip, baseOffset, l.maxBytes, l.idxEvery)
}

func (l *Log) createSegment(baseOffset uint64) error {
	seg, err := l.openSegment(baseOffset)
	if err != nil {
		return err
	}
	l.segments = append(l.segments, seg)
	return nil
}

// Append writes a new record. Returns the assigned offset.
func (l *Log) Append(timestamp int64, key, value []byte) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Roll the active segment if it's full.
	if l.active.IsFull() {
		if err := l.rollSegment(); err != nil {
			return 0, fmt.Errorf("log: roll segment: %w", err)
		}
	}

	return l.active.Append(timestamp, key, value)
}

// rollSegment seals the current active segment and creates a new one.
func (l *Log) rollSegment() error {
	if err := l.active.Sync(); err != nil {
		return err
	}
	nextBase := l.active.NextOffset()
	return l.createSegment(nextBase)
}

// Read returns the record at the given offset.
// Uses binary search on segment list (O(log S)) then linear scan within segment.
func (l *Log) Read(offset uint64) (*Record, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	seg := l.findSegment(offset)
	if seg == nil {
		return nil, fmt.Errorf("log: offset %d not found in any segment", offset)
	}

	// Find the best file position from the index.
	startPos := l.indexLookup(seg, offset)
	return seg.Read(offset, startPos)
}

// findSegment binary-searches for the segment whose baseOffset <= target offset.
func (l *Log) findSegment(offset uint64) *Segment {
	n := len(l.segments)
	idx := sort.Search(n, func(i int) bool {
		return l.segments[i].BaseOffset() > offset
	}) - 1
	if idx < 0 {
		return nil
	}
	return l.segments[idx]
}

// indexLookup reads the segment's .index file and binary-searches for the
// largest entry whose LogOffset <= target offset. Returns the file position.
//
// Why sparse? A dense index (one entry per record) would consume as much memory
// as the records themselves for small messages. A sparse index (one entry per
// 4 KiB of log data) gives O(log N/4096) lookups with tiny memory footprint.
// After finding the index entry, we scan forward in the log (at most 4 KiB).
func (l *Log) indexLookup(seg *Segment, targetOffset uint64) int64 {
	_, ip := l.segmentPaths(seg.BaseOffset())
	data, err := os.ReadFile(ip)
	if err != nil || len(data) < 16 {
		return 0 // no index — scan from start of segment
	}

	numEntries := len(data) / 16
	// Binary search: find largest entry with LogOffset <= targetOffset.
	lo, hi := 0, numEntries-1
	bestPos := int64(0)
	for lo <= hi {
		mid := (lo + hi) / 2
		entryOffset := readUint64BE(data[mid*16:])
		entryFilePos := readUint64BE(data[mid*16+8:])
		if entryOffset <= targetOffset {
			bestPos = int64(entryFilePos)
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return bestPos
}

func readUint64BE(b []byte) uint64 {
	return uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 |
		uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
}

// NextOffset returns the offset that will be assigned to the next appended record.
func (l *Log) NextOffset() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.active.NextOffset()
}

// OldestOffset returns the first available offset (base of oldest segment).
func (l *Log) OldestOffset() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.segments) == 0 {
		return 0
	}
	return l.segments[0].BaseOffset()
}

// Sync flushes the active segment to disk.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active.Sync()
}

// Close syncs and closes all segments.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, seg := range l.segments {
		if err := seg.Close(); err != nil {
			return err
		}
	}
	return nil
}

// ReadBatch reads up to maxMessages records starting at startOffset.
func (l *Log) ReadBatch(startOffset uint64, maxMessages int) ([]*Record, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	var records []*Record
	offset := startOffset
	nextOff := l.active.NextOffset()

	for len(records) < maxMessages && offset < nextOff {
		seg := l.findSegment(offset)
		if seg == nil {
			break
		}
		startPos := l.indexLookup(seg, offset)
		rec, err := seg.Read(offset, startPos)
		if err != nil {
			break
		}
		records = append(records, rec)
		offset++
	}
	return records, nil
}
