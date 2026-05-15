// Tests for the FluxMQ wire protocol frame encoder/decoder.
// Coverage targets: 100% on frame.go, >90% on validation.go.
//
// Test philosophy used here:
// - Table-driven tests for encode/decode round-trips (exhaustive, readable)
// - Explicit error-path tests for every validation branch (a production broker
//   that panics on bad input is worse than one that serves wrong data)
// - No external dependencies — stdlib only
package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"strings"
	"testing"
)

// ─── Helper: buildRawHeader ────────────────────────────────────────────────────
// Builds a valid 16-byte header byte slice for a given set of fields.
// Reused across many tests to avoid repetition.
func buildRawHeader(t *testing.T, msgType MessageType, correlationID, payloadLength uint32) []byte {
	t.Helper()
	buf := make([]byte, HeaderSize)
	buf[0] = MagicByte0
	buf[1] = MagicByte1
	buf[2] = CurrentVersion
	buf[3] = byte(msgType)
	binary.BigEndian.PutUint32(buf[4:8], correlationID)
	binary.BigEndian.PutUint32(buf[8:12], payloadLength)
	checksum := crc32.Checksum(buf[:checksumCoveredBytes], crcTable)
	binary.BigEndian.PutUint32(buf[12:16], checksum)
	return buf
}

// ─── EncodeHeader ─────────────────────────────────────────────────────────────

func TestEncodeHeader_MagicBytes(t *testing.T) {
	buf := make([]byte, HeaderSize)
	EncodeHeader(buf, Header{Version: CurrentVersion, Type: TypeHeartbeat})
	if buf[0] != MagicByte0 || buf[1] != MagicByte1 {
		t.Errorf("magic bytes: got [%02X %02X] want [%02X %02X]",
			buf[0], buf[1], MagicByte0, MagicByte1)
	}
}

func TestEncodeHeader_ChecksumIsCorrect(t *testing.T) {
	buf := make([]byte, HeaderSize)
	h := Header{Version: CurrentVersion, Type: TypeProduce, CorrelationID: 42, PayloadLength: 100}
	EncodeHeader(buf, h)

	want := crc32.Checksum(buf[:checksumCoveredBytes], crcTable)
	got := binary.BigEndian.Uint32(buf[12:16])
	if got != want {
		t.Errorf("checksum: got 0x%08X want 0x%08X", got, want)
	}
}

func TestEncodeHeader_PanicsOnShortBuffer(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic on undersized buffer, got none")
		}
	}()
	buf := make([]byte, 4) // too short
	EncodeHeader(buf, Header{})
}

func TestEncodeHeader_AllFieldsRoundTrip(t *testing.T) {
	cases := []struct {
		name          string
		msgType       MessageType
		correlationID uint32
		payloadLen    uint32
	}{
		{"produce zero", TypeProduce, 0, 0},
		{"fetch max correlation", TypeFetch, 0xFFFFFFFF, 1024},
		{"ack", TypeACK, 12345, 8},
		{"replicate large payload", TypeReplicate, 1, 1000000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, HeaderSize)
			h := Header{
				Version:       CurrentVersion,
				Type:          tc.msgType,
				CorrelationID: tc.correlationID,
				PayloadLength: tc.payloadLen,
			}
			EncodeHeader(buf, h)

			if buf[2] != CurrentVersion {
				t.Errorf("version: got %02X want %02X", buf[2], CurrentVersion)
			}
			if MessageType(buf[3]) != tc.msgType {
				t.Errorf("type: got %02X want %02X", buf[3], tc.msgType)
			}
			if binary.BigEndian.Uint32(buf[4:8]) != tc.correlationID {
				t.Errorf("correlationID: got %d want %d",
					binary.BigEndian.Uint32(buf[4:8]), tc.correlationID)
			}
			if binary.BigEndian.Uint32(buf[8:12]) != tc.payloadLen {
				t.Errorf("payloadLength: got %d want %d",
					binary.BigEndian.Uint32(buf[8:12]), tc.payloadLen)
			}
		})
	}
}

// ─── ReadFrame — Happy Path ────────────────────────────────────────────────────

func TestReadFrame_EmptyPayload(t *testing.T) {
	header := buildRawHeader(t, TypeHeartbeat, 99, 0)
	frame, err := ReadFrame(bytes.NewReader(header))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if frame.Header.Type != TypeHeartbeat {
		t.Errorf("type: got %v want %v", frame.Header.Type, TypeHeartbeat)
	}
	if frame.Header.CorrelationID != 99 {
		t.Errorf("correlationID: got %d want 99", frame.Header.CorrelationID)
	}
	if len(frame.Payload) != 0 {
		t.Errorf("payload: expected empty, got %d bytes", len(frame.Payload))
	}
}

func TestReadFrame_WithPayload(t *testing.T) {
	payload := []byte("hello fluxmq")
	header := buildRawHeader(t, TypeProduce, 7, uint32(len(payload)))
	data := append(header, payload...)

	frame, err := ReadFrame(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(frame.Payload, payload) {
		t.Errorf("payload mismatch: got %q want %q", frame.Payload, payload)
	}
}

// Round-trip: encode a frame, decode it, verify all fields are identical.
func TestEncodeFrame_ReadFrame_RoundTrip(t *testing.T) {
	original := Header{
		Version:       CurrentVersion,
		Type:          TypeFetch,
		CorrelationID: 0xDEADBEEF,
	}
	payload := []byte{0x01, 0x02, 0x03, 0x04}

	encoded := EncodeFrame(original, payload)
	decoded, err := ReadFrame(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}

	if decoded.Header.Type != original.Type {
		t.Errorf("type: got %v want %v", decoded.Header.Type, original.Type)
	}
	if decoded.Header.CorrelationID != original.CorrelationID {
		t.Errorf("correlationID: got %d want %d", decoded.Header.CorrelationID, original.CorrelationID)
	}
	if decoded.Header.PayloadLength != uint32(len(payload)) {
		t.Errorf("payloadLength: got %d want %d", decoded.Header.PayloadLength, len(payload))
	}
	if !bytes.Equal(decoded.Payload, payload) {
		t.Errorf("payload: got %v want %v", decoded.Payload, payload)
	}
}

// ─── ReadFrame — Error Paths ───────────────────────────────────────────────────

func TestReadFrame_BadMagic(t *testing.T) {
	header := buildRawHeader(t, TypeHeartbeat, 1, 0)
	header[0] = 0x00 // corrupt magic byte 0
	// Recompute checksum so the test isolates the magic check, not CRC check.
	checksum := crc32.Checksum(header[:checksumCoveredBytes], crcTable)
	binary.BigEndian.PutUint32(header[12:16], checksum)

	_, err := ReadFrame(bytes.NewReader(header))
	if err != ErrBadMagic {
		t.Errorf("expected ErrBadMagic, got: %v", err)
	}
}

func TestReadFrame_UnsupportedVersion(t *testing.T) {
	header := buildRawHeader(t, TypeHeartbeat, 1, 0)
	header[2] = 0xFF // unknown version
	// Recompute checksum after modifying the version byte.
	checksum := crc32.Checksum(header[:checksumCoveredBytes], crcTable)
	binary.BigEndian.PutUint32(header[12:16], checksum)

	_, err := ReadFrame(bytes.NewReader(header))
	if err == nil || !strings.Contains(err.Error(), "unsupported version") {
		t.Errorf("expected unsupported version error, got: %v", err)
	}
}

func TestReadFrame_BadHeaderChecksum(t *testing.T) {
	header := buildRawHeader(t, TypeHeartbeat, 1, 0)
	header[12] ^= 0xFF // flip bits in checksum field

	_, err := ReadFrame(bytes.NewReader(header))
	// errors.Is unwraps the chain: ReadFrame wraps ErrHeaderChecksumMismatch
	// with fmt.Errorf("%w", ...) adding context. == would fail on a wrapped error.
	if !errors.Is(err, ErrHeaderChecksumMismatch) {
		t.Errorf("expected ErrHeaderChecksumMismatch, got: %v", err)
	}
}

func TestReadFrame_UnknownMessageType(t *testing.T) {
	header := buildRawHeader(t, TypeHeartbeat, 1, 0)
	header[3] = 0xFF // unknown message type
	// Recompute checksum.
	checksum := crc32.Checksum(header[:checksumCoveredBytes], crcTable)
	binary.BigEndian.PutUint32(header[12:16], checksum)

	_, err := ReadFrame(bytes.NewReader(header))
	if err == nil || !strings.Contains(err.Error(), "unknown message type") {
		t.Errorf("expected unknown message type error, got: %v", err)
	}
}

func TestReadFrame_PayloadTooLarge(t *testing.T) {
	// Set PayloadLength to MaxPayloadBytes + 1.
	header := buildRawHeader(t, TypeProduce, 1, MaxPayloadBytes+1)

	_, err := ReadFrame(bytes.NewReader(header))
	// Same fix: ErrPayloadTooLarge is wrapped with fmt.Errorf("%w"), use errors.Is.
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Errorf("expected ErrPayloadTooLarge, got: %v", err)
	}
}

func TestReadFrame_TruncatedHeader(t *testing.T) {
	// Only 8 bytes — not a full header.
	data := []byte{MagicByte0, MagicByte1, CurrentVersion, byte(TypeHeartbeat), 0, 0, 0, 1}
	_, err := ReadFrame(bytes.NewReader(data))
	if err == nil {
		t.Error("expected error on truncated header, got nil")
	}
}

func TestReadFrame_TruncatedPayload(t *testing.T) {
	// Header declares 10 bytes of payload but we only provide 5.
	header := buildRawHeader(t, TypeProduce, 1, 10)
	data := append(header, []byte{1, 2, 3, 4, 5}...) // only 5 of 10 bytes

	_, err := ReadFrame(bytes.NewReader(data))
	if err == nil {
		t.Error("expected error on truncated payload, got nil")
	}
}

func TestReadFrame_EOF(t *testing.T) {
	_, err := ReadFrame(bytes.NewReader([]byte{}))
	// io.ReadFull returns io.EOF when zero bytes are read on an empty reader.
	if err == nil {
		t.Error("expected EOF error, got nil")
	}
}

// ─── WriteFrame ───────────────────────────────────────────────────────────────

func TestWriteFrame_RoundTrip(t *testing.T) {
	var buf bytes.Buffer
	h := Header{Version: CurrentVersion, Type: TypeACK, CorrelationID: 100}
	payload := BuildACKPayload(42)

	err := WriteFrame(&buf, h, payload)
	if err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}

	frame, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if frame.Header.Type != TypeACK {
		t.Errorf("type: got %v want ACK", frame.Header.Type)
	}
	offset, err := DecodeACKPayload(frame.Payload)
	if err != nil {
		t.Fatalf("DecodeACKPayload: %v", err)
	}
	if offset != 42 {
		t.Errorf("baseOffset: got %d want 42", offset)
	}
}

func TestWriteFrame_WriterError(t *testing.T) {
	// errWriter always returns an error on Write.
	err := WriteFrame(errWriter{}, Header{Version: CurrentVersion, Type: TypeHeartbeat}, nil)
	if err == nil {
		t.Error("expected write error, got nil")
	}
}

// errWriter implements io.Writer and always fails.
type errWriter struct{}

func (errWriter) Write(_ []byte) (int, error) { return 0, io.ErrClosedPipe }

// ─── Payload Codec Tests ───────────────────────────────────────────────────────

func TestBuildDecodeErrorPayload_RoundTrip(t *testing.T) {
	cases := []struct {
		code    ErrorCode
		message string
	}{
		{ErrUnknownTopic, "topic 'orders' not found"},
		{ErrBackpressure, "write queue full"},
		{ErrInternal, ""},                            // empty message
		{ErrInvalidFrame, strings.Repeat("x", 1000)}, // long message
	}
	for _, tc := range cases {
		payload := BuildErrorPayload(tc.code, tc.message)
		gotCode, gotMsg, err := DecodeErrorPayload(payload)
		if err != nil {
			t.Errorf("DecodeErrorPayload(%v): %v", tc.code, err)
			continue
		}
		if gotCode != tc.code {
			t.Errorf("code: got %v want %v", gotCode, tc.code)
		}
		if gotMsg != tc.message {
			t.Errorf("message: got %q want %q", gotMsg, tc.message)
		}
	}
}

func TestDecodeErrorPayload_TooShort(t *testing.T) {
	_, _, err := DecodeErrorPayload([]byte{0x01, 0x00}) // only 2 bytes
	if err == nil {
		t.Error("expected error on short payload, got nil")
	}
}

func TestBuildDecodeACKPayload_RoundTrip(t *testing.T) {
	offsets := []int64{0, 1, 1024, 1<<62 - 1}
	for _, offset := range offsets {
		payload := BuildACKPayload(offset)
		got, err := DecodeACKPayload(payload)
		if err != nil {
			t.Errorf("DecodeACKPayload(%d): %v", offset, err)
			continue
		}
		if got != offset {
			t.Errorf("offset: got %d want %d", got, offset)
		}
	}
}

func TestDecodeACKPayload_TooShort(t *testing.T) {
	_, err := DecodeACKPayload([]byte{0x01, 0x02}) // only 2 bytes
	if err == nil {
		t.Error("expected error on short ACK payload, got nil")
	}
}

// ─── MessageType.IsValid ──────────────────────────────────────────────────────

func TestMessageType_IsValid(t *testing.T) {
	valid := []MessageType{
		TypeProduce, TypeFetch, TypeCreateTopic, TypeDeleteTopic,
		TypeListTopics, TypeACK, TypeError, TypeHeartbeat, TypeHeartbeatACK,
		TypeJoinGroup, TypeLeaveGroup, TypeSyncGroup,
		TypeCommitOffset, TypeFetchOffset, TypeReplicate,
	}
	for _, mt := range valid {
		if !mt.IsValid() {
			t.Errorf("MessageType(0x%02X).IsValid() = false, want true", byte(mt))
		}
	}
	invalid := []MessageType{0x00, 0x10, 0xFF}
	for _, mt := range invalid {
		if mt.IsValid() {
			t.Errorf("MessageType(0x%02X).IsValid() = true, want false", byte(mt))
		}
	}
}

// ─── ErrorCode.IsRetryable ────────────────────────────────────────────────────

func TestErrorCode_IsRetryable(t *testing.T) {
	retryable := []ErrorCode{ErrBackpressure, ErrNotLeader, ErrInternal}
	for _, ec := range retryable {
		if !ec.IsRetryable() {
			t.Errorf("%v.IsRetryable() = false, want true", ec)
		}
	}
	permanent := []ErrorCode{
		ErrUnknownTopic, ErrPartitionNotFound, ErrInvalidOffset,
		ErrMessageTooLarge, ErrTopicExists, ErrInvalidFrame, ErrAuthFailed,
	}
	for _, ec := range permanent {
		if ec.IsRetryable() {
			t.Errorf("%v.IsRetryable() = true, want false", ec)
		}
	}
}

// ─── Validation Tests ─────────────────────────────────────────────────────────

func TestValidateTopicName(t *testing.T) {
	valid := []string{"orders", "my-topic", "topic.v2", "topic_1"}
	for _, name := range valid {
		if err := ValidateTopicName(name); err != nil {
			t.Errorf("ValidateTopicName(%q) unexpected error: %v", name, err)
		}
	}
	invalid := []string{
		"",                          // empty
		strings.Repeat("a", 256),    // too long
		"topic with spaces",         // illegal character
		"topic/with/slashes",        // path traversal attempt
		"../../etc/passwd",          // obvious path traversal
		"topic\x00null",             // null byte
	}
	for _, name := range invalid {
		if err := ValidateTopicName(name); err == nil {
			t.Errorf("ValidateTopicName(%q) expected error, got nil", name)
		}
	}
}

func TestValidateBatchCount(t *testing.T) {
	if err := ValidateBatchCount(0); err == nil {
		t.Error("batch count 0: expected error")
	}
	if err := ValidateBatchCount(1); err != nil {
		t.Errorf("batch count 1: unexpected error: %v", err)
	}
	if err := ValidateBatchCount(MaxBatchCount + 1); err == nil {
		t.Error("batch count > max: expected error")
	}
}

func TestValidateMessageSize(t *testing.T) {
	if err := ValidateMessageSize(0, 0); err != nil {
		t.Errorf("zero size: unexpected error: %v", err)
	}
	if err := ValidateMessageSize(MaxMessageBytes, 1); err == nil {
		t.Error("oversized: expected error")
	}
}

func TestValidateStartOffset(t *testing.T) {
	valid := []int64{OffsetEarliest, OffsetLatest, 0, 1000, 1<<60 - 1}
	for _, o := range valid {
		if err := ValidateStartOffset(o); err != nil {
			t.Errorf("offset %d: unexpected error: %v", o, err)
		}
	}
	if err := ValidateStartOffset(-3); err == nil {
		t.Error("offset -3: expected error")
	}
}

// ─── Benchmark ────────────────────────────────────────────────────────────────
// Run with: go test -bench=. -benchmem ./internal/protocol/

// BenchmarkEncodeHeader measures the cost of encoding a single 16-byte header.
// This runs on every outbound frame — it must be near-zero cost.
func BenchmarkEncodeHeader(b *testing.B) {
	buf := make([]byte, HeaderSize)
	h := Header{Version: CurrentVersion, Type: TypeProduce, CorrelationID: 42, PayloadLength: 1024}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		EncodeHeader(buf, h)
	}
}

// BenchmarkReadFrame measures full frame decoding including CRC validation.
// Represents the cost per inbound message on the broker's receive path.
func BenchmarkReadFrame(b *testing.B) {
	payload := make([]byte, 1024)
	frame := EncodeFrame(Header{Version: CurrentVersion, Type: TypeProduce, CorrelationID: 1}, payload)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r := bytes.NewReader(frame)
		if _, err := ReadFrame(r); err != nil {
			b.Fatal(err)
		}
	}
}
