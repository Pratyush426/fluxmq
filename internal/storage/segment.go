// Package storage — single log segment (.log file + .index file).
// A segment is an append-only binary file. When it exceeds maxBytes it is
// "rolled": sealed as read-only, and a new segment takes over.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// ErrCorruptRecord is returned when a record's CRC32 does not match.
var ErrCorruptRecord = errors.New("storage: corrupt record (CRC32 mismatch)")

// Record is one message stored on disk.
type Record struct {
	Offset    uint64
	Timestamp int64
	Key       []byte
	Value     []byte
}

// On-disk record layout (variable length):
//   [offset:8][timestamp:8][keyLen:4][key:N][valueLen:4][value:M][crc32:4]
// Total overhead per record: 28 bytes + key + value.

const recordHeaderSize = 8 + 8 + 4 // offset + timestamp + keyLen
const recordFooterSize = 4 + 4      // valueLen + crc32

// Segment is a single .log file with its companion .index file.
// All writes are appends; reads seek to arbitrary positions via the index.
type Segment struct {
	mu          sync.RWMutex
	baseOffset  uint64   // first offset stored in this segment (in filename)
	nextOffset  uint64   // next offset to be assigned
	logFile     *os.File // the .log data file
	indexFile   *os.File // the .index file (sparse, fixed 16-byte entries)
	logSize     int64    // current byte size of logFile
	maxBytes    int64    // roll when logSize >= maxBytes
	indexEvery  int64    // write index entry every N bytes
	bytesNIndex int64    // bytes written since last index entry
}

// OpenSegment opens an existing segment or creates a new one.
// logPath is the full path to the .log file; indexPath to the .index file.
func OpenSegment(logPath, indexPath string, baseOffset uint64, maxBytes, indexEvery int64) (*Segment, error) {
	// O_RDWR|O_CREATE|O_APPEND: read-write, create if missing, writes always append.
	lf, err := os.OpenFile(logPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("segment: open log %s: %w", logPath, err)
	}

	idxf, err := os.OpenFile(indexPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		lf.Close()
		return nil, fmt.Errorf("segment: open index %s: %w", indexPath, err)
	}

	info, err := lf.Stat()
	if err != nil {
		lf.Close()
		idxf.Close()
		return nil, fmt.Errorf("segment: stat log: %w", err)
	}

	// Recover nextOffset by scanning existing records (on startup after crash).
	nextOff := baseOffset
	if info.Size() > 0 {
		nextOff, err = recoverNextOffset(lf, baseOffset)
		if err != nil {
			lf.Close()
			idxf.Close()
			return nil, fmt.Errorf("segment: recover offsets: %w", err)
		}
	}

	return &Segment{
		baseOffset: baseOffset,
		nextOffset: nextOff,
		logFile:    lf,
		indexFile:  idxf,
		logSize:    info.Size(),
		maxBytes:   maxBytes,
		indexEvery: indexEvery,
	}, nil
}

// recoverNextOffset reads through the log file to find the highest offset + 1.
func recoverNextOffset(f *os.File, baseOffset uint64) (uint64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	highest := baseOffset
	var hdr [recordHeaderSize]byte
	for {
		_, err := io.ReadFull(f, hdr[:])
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return 0, err
		}
		offset := binary.BigEndian.Uint64(hdr[0:8])
		keyLen := binary.BigEndian.Uint32(hdr[16:20])
		// skip key + valueLen + value + crc
		var vlenBuf [4]byte
		if _, err := f.Seek(int64(keyLen), io.SeekCurrent); err != nil {
			break
		}
		if _, err := io.ReadFull(f, vlenBuf[:]); err != nil {
			break
		}
		vlen := binary.BigEndian.Uint32(vlenBuf[:])
		if _, err := f.Seek(int64(vlen)+4, io.SeekCurrent); err != nil { // +4 = crc
			break
		}
		if offset >= highest {
			highest = offset + 1
		}
	}
	return highest, nil
}

// Append writes a record to the segment. Returns the assigned offset.
// Thread-safe: holds write lock for the duration of the write.
func (s *Segment) Append(timestamp int64, key, value []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	offset := s.nextOffset

	// Build the record bytes in memory before any write.
	// All-or-nothing: if encoding fails, nothing is written.
	rec := encodeRecord(offset, timestamp, key, value)

	// Write to log file. O_APPEND guarantees atomicity at the OS level for
	// writes smaller than PIPE_BUF (~4KB on Linux). For larger records we
	// accept the risk — a real system would use a WAL or fsync per record.
	pos := s.logSize // position before write = index entry position
	n, err := s.logFile.Write(rec)
	if err != nil {
		return 0, fmt.Errorf("segment: append offset=%d: %w", offset, err)
	}
	s.logSize += int64(n)
	s.nextOffset++

	// Write sparse index entry every indexEvery bytes.
	s.bytesNIndex += int64(n)
	if s.bytesNIndex >= s.indexEvery {
		if err := s.writeIndexEntry(offset, uint64(pos)); err != nil {
			// Non-fatal: index is for fast lookup, not correctness.
			// Log in production; here we return the error for visibility.
			return offset, fmt.Errorf("segment: index write: %w", err)
		}
		s.bytesNIndex = 0
	}

	return offset, nil
}

// encodeRecord serialises a record to bytes including CRC32.
func encodeRecord(offset uint64, timestamp int64, key, value []byte) []byte {
	size := recordHeaderSize + len(key) + 4 + len(value) + 4
	buf := make([]byte, 0, size)
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], offset)
	buf = append(buf, tmp[:]...)
	binary.BigEndian.PutUint64(tmp[:], uint64(timestamp))
	buf = append(buf, tmp[:]...)
	binary.BigEndian.PutUint32(tmp[:4], uint32(len(key)))
	buf = append(buf, tmp[:4]...)
	buf = append(buf, key...)
	binary.BigEndian.PutUint32(tmp[:4], uint32(len(value)))
	buf = append(buf, tmp[:4]...)
	buf = append(buf, value...)
	crc := computeCRC32(buf)
	buf = appendUint32BE(buf, crc)
	return buf
}

// writeIndexEntry appends a fixed 16-byte entry: [logOffset:8][filePos:8].
func (s *Segment) writeIndexEntry(logOffset, filePos uint64) error {
	var entry [16]byte
	binary.BigEndian.PutUint64(entry[0:8], logOffset)
	binary.BigEndian.PutUint64(entry[8:16], filePos)
	_, err := s.indexFile.Write(entry[:])
	return err
}

// Read returns the record at the given offset by scanning from startPos.
// startPos comes from the index binary search in log.go.
func (s *Segment) Read(offset uint64, startPos int64) (*Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Read from a specific position without seeking the shared file handle.
	// ReadAt is safe for concurrent calls (pread syscall on POSIX).
	data, err := s.readRecordAt(startPos, offset)
	if err != nil {
		return nil, err
	}
	return data, nil
}

// readRecordAt reads records sequentially from startPos until it finds offset.
func (s *Segment) readRecordAt(startPos int64, targetOffset uint64) (*Record, error) {
	pos := startPos
	for {
		// Read fixed header: offset(8) + timestamp(8) + keyLen(4) = 20 bytes
		var hdr [20]byte
		if _, err := s.logFile.ReadAt(hdr[:], pos); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil, fmt.Errorf("storage: offset %d not found", targetOffset)
			}
			return nil, fmt.Errorf("storage: read header at %d: %w", pos, err)
		}
		recOffset := binary.BigEndian.Uint64(hdr[0:8])
		timestamp := int64(binary.BigEndian.Uint64(hdr[8:16]))
		keyLen := binary.BigEndian.Uint32(hdr[16:20])

		// Read key + valueLen(4) + value + crc(4)
		// First read keyLen bytes to get valueLen
		keyValCRCBuf := make([]byte, int(keyLen)+4)
		if _, err := s.logFile.ReadAt(keyValCRCBuf, pos+20); err != nil {
			return nil, fmt.Errorf("storage: read key at %d: %w", pos, err)
		}
		key := keyValCRCBuf[:keyLen]
		valueLen := binary.BigEndian.Uint32(keyValCRCBuf[keyLen : keyLen+4])

		valueCRCBuf := make([]byte, int(valueLen)+4)
		if _, err := s.logFile.ReadAt(valueCRCBuf, pos+20+int64(keyLen)+4); err != nil {
			return nil, fmt.Errorf("storage: read value at %d: %w", pos, err)
		}
		value := valueCRCBuf[:valueLen]
		storedCRC := binary.BigEndian.Uint32(valueCRCBuf[valueLen : valueLen+4])

		// Verify CRC over everything except the CRC field itself.
		recordBytes := encodeRecord(recOffset, timestamp, key, value)
		expectedCRC := binary.BigEndian.Uint32(recordBytes[len(recordBytes)-4:])
		if storedCRC != expectedCRC {
			return nil, fmt.Errorf("%w: offset=%d pos=%d stored=0x%08X expected=0x%08X",
				ErrCorruptRecord, recOffset, pos, storedCRC, expectedCRC)
		}

		recordSize := int64(20 + keyLen + 4 + valueLen + 4)
		if recOffset == targetOffset {
			return &Record{
				Offset:    recOffset,
				Timestamp: timestamp,
				Key:       key,
				Value:     value,
			}, nil
		}
		pos += recordSize
	}
}

// IsFull reports whether the segment has reached its size limit.
func (s *Segment) IsFull() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.logSize >= s.maxBytes
}

// NextOffset returns the next offset to be assigned.
func (s *Segment) NextOffset() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextOffset
}

// BaseOffset returns the first offset of this segment.
func (s *Segment) BaseOffset() uint64 { return s.baseOffset }

// Size returns the current byte size of the log file.
func (s *Segment) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.logSize
}

// Sync flushes the log and index files to disk.
func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.logFile.Sync(); err != nil {
		return fmt.Errorf("segment: sync log: %w", err)
	}
	if err := s.indexFile.Sync(); err != nil {
		return fmt.Errorf("segment: sync index: %w", err)
	}
	return nil
}

// Close flushes and closes both files.
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.logFile.Sync(); err != nil {
		return fmt.Errorf("segment: close sync log: %w", err)
	}
	if err := s.logFile.Close(); err != nil {
		return fmt.Errorf("segment: close log: %w", err)
	}
	if err := s.indexFile.Sync(); err != nil {
		return fmt.Errorf("segment: close sync index: %w", err)
	}
	return s.indexFile.Close()
}
