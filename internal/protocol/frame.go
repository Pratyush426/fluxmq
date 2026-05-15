// Package protocol implements binary frame encoding and decoding for the
// FluxMQ wire protocol (FMBWP v1). See docs/PROTOCOL.md for the full spec.
//
// Frame layout (16-byte header):
//   [0:2]  Magic       0x46 0x4D
//   [2]    Version     0x01
//   [3]    MessageType (see types.go)
//   [4:8]  CorrelationID  uint32 BE
//   [8:12] PayloadLength  uint32 BE
//   [12:16] HeaderChecksum CRC32 of [0:12]
package protocol

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

// crcTable is the IEEE CRC32 polynomial table, pre-computed once at init time.
// Using the package-level variable avoids re-creating the table on every frame.
// [PROD NOTE] crc32.IEEETable is already a package-level singleton in stdlib —
// we alias it here for clarity and to make the intent explicit in code review.
var crcTable = crc32.IEEETable

// Header represents the decoded 16-byte frame header.
// All integer fields are stored in host byte order after decoding.
type Header struct {
	Version       byte        // Protocol version byte
	Type          MessageType // Operation code
	CorrelationID uint32      // Client-assigned request ID
	PayloadLength uint32      // Byte length of the following payload
}

// Frame is a fully decoded protocol frame: header metadata + raw payload bytes.
// The payload is message-type-specific and decoded by the handler layer.
type Frame struct {
	Header  Header
	Payload []byte // raw payload bytes, length == Header.PayloadLength
}

// ─── Encoding ─────────────────────────────────────────────────────────────────

// EncodeHeader writes the 16-byte binary header into dst.
// dst MUST be at least HeaderSize (16) bytes long.
//
// Why write into a caller-supplied slice instead of allocating?
// The broker's write path calls this thousands of times per second. Allocating
// a new 16-byte slice each time would flood the GC. The caller reuses a buffer.
func EncodeHeader(dst []byte, h Header) {
	// Guard: caller must provide a correctly-sized buffer.
	// This is a programming error — panic is correct (not a runtime error).
	if len(dst) < HeaderSize {
		panic(fmt.Sprintf("protocol: EncodeHeader dst too short: need %d got %d", HeaderSize, len(dst)))
	}

	// Magic bytes — always 0x46 0x4D ("FM").
	dst[0] = MagicByte0
	dst[1] = MagicByte1

	// Version and message type are single bytes.
	dst[2] = h.Version
	dst[3] = byte(h.Type)

	// CorrelationID at offset 4 — big-endian uint32.
	// Why BE? Network byte order standard (RFC 1700). All wire integers use BE.
	binary.BigEndian.PutUint32(dst[4:8], h.CorrelationID)

	// PayloadLength at offset 8 — big-endian uint32.
	binary.BigEndian.PutUint32(dst[8:12], h.PayloadLength)

	// HeaderChecksum at offset 12 — CRC32/IEEE of bytes [0:12].
	// Computed LAST, after all other fields are written.
	checksum := crc32.Checksum(dst[:checksumCoveredBytes], crcTable)
	binary.BigEndian.PutUint32(dst[12:16], checksum)
}

// EncodeFrame returns a single byte slice containing the complete frame
// (16-byte header + payload). Used for testing and the CLI tool where
// per-call allocation is acceptable.
//
// [PROD NOTE] The broker's hot path uses a pooled write buffer + EncodeHeader
// directly to avoid this allocation. See internal/broker/handler.go.
func EncodeFrame(h Header, payload []byte) []byte {
	h.PayloadLength = uint32(len(payload)) // always authoritative
	buf := make([]byte, HeaderSize+len(payload))
	EncodeHeader(buf[:HeaderSize], h)
	copy(buf[HeaderSize:], payload)
	return buf
}

// ─── Decoding ─────────────────────────────────────────────────────────────────

// ReadFrame reads exactly one complete frame from r.
//
// Read sequence (critical — do not change the order):
//  1. io.ReadFull for exactly HeaderSize bytes.
//  2. Validate magic bytes — drop connection immediately on mismatch.
//  3. Validate version byte.
//  4. Validate HeaderChecksum.
//  5. Validate PayloadLength against MaxPayloadBytes.
//  6. io.ReadFull for exactly PayloadLength bytes.
//
// [JUNIOR TRAP] Using r.Read() instead of io.ReadFull():
//   r.Read(buf) may return fewer bytes than requested — TCP delivers data in
//   segments. io.ReadFull loops until len(buf) bytes are read or an error
//   occurs. For binary framing, io.ReadFull is NOT optional.
//
// [JUNIOR TRAP] Reading header and payload in one shot (e.g., 4096-byte buffer):
//   You cannot know the payload length until you have decoded the header.
//   Reading more bytes than the header "consumes" bytes from the next frame.
//   Always read header first, decode PayloadLength, then read payload.
func ReadFrame(r io.Reader) (*Frame, error) {
	// ── Step 1: Read exactly 16 header bytes ────────────────────────────────
	var headerBuf [HeaderSize]byte

	// io.ReadFull reads exactly len(p) bytes. Returns io.ErrUnexpectedEOF if
	// the connection closes mid-header — this is a clean disconnect detection.
	if _, err := io.ReadFull(r, headerBuf[:]); err != nil {
		return nil, fmt.Errorf("protocol: reading header: %w", err)
	}

	// ── Step 2: Validate magic bytes ────────────────────────────────────────
	// This is the first check — before touching any other field — so that
	// garbage connections are rejected with zero heap allocation.
	if headerBuf[0] != MagicByte0 || headerBuf[1] != MagicByte1 {
		return nil, ErrBadMagic
	}

	// ── Step 3: Validate version ─────────────────────────────────────────────
	version := headerBuf[2]
	if version != CurrentVersion {
		return nil, fmt.Errorf("%w: got 0x%02X want 0x%02X", ErrUnsupportedVersion, version, CurrentVersion)
	}

	// ── Step 4: Validate header CRC32 ───────────────────────────────────────
	// Compute CRC over the first 12 bytes (everything except the checksum field).
	// Compare against the 4 bytes at offset 12.
	receivedCRC := binary.BigEndian.Uint32(headerBuf[12:16])
	computedCRC := crc32.Checksum(headerBuf[:checksumCoveredBytes], crcTable)
	if receivedCRC != computedCRC {
		// Log context: include the received vs computed values so operators can
		// distinguish bit-flips from intentional tampering.
		return nil, fmt.Errorf("%w: received=0x%08X computed=0x%08X",
			ErrHeaderChecksumMismatch, receivedCRC, computedCRC)
	}

	// ── Step 5: Validate and extract remaining header fields ─────────────────
	msgType := MessageType(headerBuf[3])
	if !msgType.IsValid() {
		return nil, fmt.Errorf("%w: 0x%02X", ErrUnknownMessageType, byte(msgType))
	}

	correlationID := binary.BigEndian.Uint32(headerBuf[4:8])
	payloadLength := binary.BigEndian.Uint32(headerBuf[8:12])

	// Bounds-check PayloadLength before allocating. Without this, a frame with
	// PayloadLength=0xFFFFFFFF (4 GiB) would cause an OOM-kill.
	if payloadLength > MaxPayloadBytes {
		return nil, fmt.Errorf("%w: %d bytes (max %d)", ErrPayloadTooLarge, payloadLength, MaxPayloadBytes)
	}

	// ── Step 6: Read exactly PayloadLength bytes ──────────────────────────────
	// Zero-length payloads (HEARTBEAT, HEARTBEAT_ACK, LIST_TOPICS request) are
	// valid — io.ReadFull on a zero-length slice is a no-op, returning immediately.
	payload := make([]byte, payloadLength)
	if payloadLength > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, fmt.Errorf("protocol: reading payload (length=%d): %w", payloadLength, err)
		}
	}

	return &Frame{
		Header: Header{
			Version:       version,
			Type:          msgType,
			CorrelationID: correlationID,
			PayloadLength: payloadLength,
		},
		Payload: payload,
	}, nil
}

// ─── Payload Builders ─────────────────────────────────────────────────────────
// These functions build the raw payload bytes for each message type.
// The caller then wraps the payload in a Frame via EncodeFrame.

// BuildErrorPayload encodes an ERROR frame payload.
// Layout: [errorCode:1][messageLen:2][message:N]
func BuildErrorPayload(code ErrorCode, message string) []byte {
	msg := []byte(message)
	// Cap message at 65535 bytes to fit in the uint16 length field.
	if len(msg) > 65535 {
		msg = msg[:65535]
	}
	buf := make([]byte, 1+2+len(msg))
	buf[0] = byte(code)
	binary.BigEndian.PutUint16(buf[1:3], uint16(len(msg)))
	copy(buf[3:], msg)
	return buf
}

// BuildACKPayload encodes a generic ACK payload for non-FETCH responses.
// Layout: [baseOffset:8]
// baseOffset is the first offset assigned in a PRODUCE, or 0 for other ops.
func BuildACKPayload(baseOffset int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(baseOffset))
	return buf
}

// DecodeErrorPayload decodes the payload of an ERROR frame.
// Returns the error code and human-readable message.
// Uses comma-ok style internally to guard against short payloads.
//
// [JUNIOR TRAP] Unchecked slice indexing on wire data.
// A malformed ERROR frame with payloadLength=0 but code expecting 3 bytes
// would panic without bounds checks. Always validate payload length first.
func DecodeErrorPayload(payload []byte) (ErrorCode, string, error) {
	// Minimum: 1 byte code + 2 byte message length = 3 bytes.
	if len(payload) < 3 {
		return 0, "", fmt.Errorf("protocol: ERROR payload too short: %d bytes", len(payload))
	}
	code := ErrorCode(payload[0])
	msgLen := binary.BigEndian.Uint16(payload[1:3])

	// Guard: declared message length must fit in remaining bytes.
	if int(msgLen) > len(payload)-3 {
		return 0, "", fmt.Errorf("protocol: ERROR message length %d exceeds payload", msgLen)
	}
	return code, string(payload[3 : 3+msgLen]), nil
}

// DecodeACKPayload decodes a generic ACK payload and returns the base offset.
func DecodeACKPayload(payload []byte) (int64, error) {
	if len(payload) < 8 {
		return 0, fmt.Errorf("protocol: ACK payload too short: %d bytes", len(payload))
	}
	return int64(binary.BigEndian.Uint64(payload[:8])), nil
}

// WriteFrame writes a complete encoded frame to w.
// It encodes the header (including checksum), then writes header + payload
// in a single call to minimize system call overhead.
//
// [PROD NOTE] Production path would use writev(2) or a pooled buffer to avoid
// the intermediate allocation. For Phase 1 correctness is the priority.
func WriteFrame(w io.Writer, h Header, payload []byte) error {
	frame := EncodeFrame(h, payload)
	_, err := w.Write(frame)
	if err != nil {
		return fmt.Errorf("protocol: writing frame type=%s correlationID=%d: %w",
			h.Type, h.CorrelationID, err)
	}
	return nil
}
