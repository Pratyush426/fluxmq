// Package storage — CRC32 helpers shared across segment and index.
package storage

import (
	"encoding/binary"
	"hash/crc32"
)

var crcTable = crc32.IEEETable

// computeCRC32 computes CRC32/IEEE over the given bytes.
func computeCRC32(data []byte) uint32 {
	return crc32.Checksum(data, crcTable)
}

// appendUint32BE appends a uint32 big-endian to dst and returns the new slice.
func appendUint32BE(dst []byte, v uint32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return append(dst, b[:]...)
}
