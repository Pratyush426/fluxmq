// Package protocol defines every constant in the FluxMQ binary wire protocol.
// All values here are locked: changing them breaks on-wire compatibility with
// any deployed client or broker. Treat this file like a public API.
package protocol

import "errors"

// ─── Magic Bytes ─────────────────────────────────────────────────────────────
// The first two bytes of every frame. "FM" in ASCII.
// Purpose: immediate rejection of non-FluxMQ TCP connections (port scanners,
// misrouted traffic, corrupt streams) before any state is allocated.
const (
	MagicByte0 byte = 0x46 // 'F'
	MagicByte1 byte = 0x4D // 'M'
)

// ─── Protocol Version ─────────────────────────────────────────────────────────
// Increment this ONLY for breaking header changes. Non-breaking additions
// (new message types, new payload fields appended at the end) do not require a
// version bump — they are handled by the MessageType dispatch table.
const CurrentVersion byte = 0x01

// ─── Frame Geometry ──────────────────────────────────────────────────────────
const (
	// HeaderSize is the fixed size of every frame header in bytes.
	// Layout: [magic:2][version:1][type:1][correlationID:4][payloadLen:4][crc:4]
	HeaderSize = 16

	// checksumCoveredBytes is the number of header bytes covered by HeaderChecksum.
	// Bytes 0–11 are checksummed; bytes 12–15 ARE the checksum.
	checksumCoveredBytes = 12
)

// ─── Size Limits ─────────────────────────────────────────────────────────────
// Every limit is named and documented. No magic numbers in code.
// [PROD NOTE] In production these would be per-topic / per-client configurable
// via the admin API. Here they are broker-wide defaults.
const (
	// MaxPayloadBytes caps the PayloadLength field to prevent a malicious or
	// buggy client from forcing the broker to allocate gigabytes of memory.
	// 64 MiB is generous for any legitimate message batch.
	MaxPayloadBytes = 64 * 1024 * 1024 // 64 MiB

	// MaxTopicNameLen is the maximum byte length of a topic name (UTF-8).
	// 255 bytes fits in a uint8, but we use uint16 for the wire field to allow
	// future expansion. The validation cap is 255 for practical naming sanity.
	MaxTopicNameLen = 255

	// MaxGroupIDLen is the maximum byte length of a consumer group ID.
	MaxGroupIDLen = 255

	// MaxMemberIDLen is the maximum byte length of a consumer group member ID.
	MaxMemberIDLen = 255

	// MaxBatchCount is the maximum number of messages in a single PRODUCE frame.
	MaxBatchCount = 10_000

	// MaxMessageBytes is the maximum combined key+value size of a single message.
	// 1 MiB. Larger payloads should use object storage (S3 etc.) and pass
	// the reference as the message value — a standard pattern.
	MaxMessageBytes = 1 * 1024 * 1024 // 1 MiB

	// MaxPartitions is the upper bound on partitions per topic.
	MaxPartitions = 1024

	// MaxReplicationFactor caps replica count. 7 is also the maximum that makes
	// sense before quorum math produces diminishing returns.
	MaxReplicationFactor = 7

	// MaxFetchMessages caps MaxMessages in a FETCH request.
	MaxFetchMessages = 100_000

	// MaxWaitMs caps the long-poll wait time to prevent connections from being
	// held open indefinitely by a misbehaving client.
	MaxWaitMs = 60_000 // 60 seconds
)

// ─── Message Types ────────────────────────────────────────────────────────────
// MessageType is the operation code at header byte offset 3.
// Each constant is a single byte. The iota-free literal values are intentional:
// these are wire values — they must never be renumbered by accident.
type MessageType byte

const (
	TypeProduce      MessageType = 0x01 // Client → Broker: publish messages
	TypeFetch        MessageType = 0x02 // Client → Broker: consume messages
	TypeCreateTopic  MessageType = 0x03 // Client → Broker: create topic
	TypeDeleteTopic  MessageType = 0x04 // Client → Broker: delete topic
	TypeListTopics   MessageType = 0x05 // Client → Broker: list topics
	TypeACK          MessageType = 0x06 // Broker → Client: success
	TypeError        MessageType = 0x07 // Broker → Client: error
	TypeHeartbeat    MessageType = 0x08 // Bidirectional: keepalive ping
	TypeHeartbeatACK MessageType = 0x09 // Bidirectional: keepalive pong
	TypeJoinGroup    MessageType = 0x0A // Client → Broker: join consumer group
	TypeLeaveGroup   MessageType = 0x0B // Client → Broker: leave consumer group
	TypeSyncGroup    MessageType = 0x0C // Client → Broker: get partition assignment
	TypeCommitOffset MessageType = 0x0D // Client → Broker: commit offset
	TypeFetchOffset  MessageType = 0x0E // Client → Broker: get committed offset
	TypeReplicate    MessageType = 0x0F // Broker → Broker: internal replication
)

// IsValid reports whether t is a known message type.
// [JUNIOR TRAP] Without this, an unknown byte from the wire dispatches to a
// nil handler and panics. Always validate before dispatching.
func (t MessageType) IsValid() bool {
	return t >= TypeProduce && t <= TypeReplicate
}

// String returns a human-readable name for logging. Not on the wire.
func (t MessageType) String() string {
	names := map[MessageType]string{
		TypeProduce:      "PRODUCE",
		TypeFetch:        "FETCH",
		TypeCreateTopic:  "CREATE_TOPIC",
		TypeDeleteTopic:  "DELETE_TOPIC",
		TypeListTopics:   "LIST_TOPICS",
		TypeACK:          "ACK",
		TypeError:        "ERROR",
		TypeHeartbeat:    "HEARTBEAT",
		TypeHeartbeatACK: "HEARTBEAT_ACK",
		TypeJoinGroup:    "JOIN_GROUP",
		TypeLeaveGroup:   "LEAVE_GROUP",
		TypeSyncGroup:    "SYNC_GROUP",
		TypeCommitOffset: "COMMIT_OFFSET",
		TypeFetchOffset:  "FETCH_OFFSET",
		TypeReplicate:    "REPLICATE",
	}
	if name, ok := names[t]; ok {
		return name
	}
	return "UNKNOWN"
}

// ─── Error Codes ──────────────────────────────────────────────────────────────
// ErrorCode is carried in the ERROR frame payload (byte 0 of payload).
type ErrorCode byte

const (
	ErrUnknownTopic       ErrorCode = 0x01 // topic does not exist
	ErrPartitionNotFound  ErrorCode = 0x02 // partition ID out of range
	ErrInvalidOffset      ErrorCode = 0x03 // offset before start or after end
	ErrMessageTooLarge    ErrorCode = 0x04 // single message exceeds MaxMessageBytes
	ErrTopicExists        ErrorCode = 0x05 // CreateTopic called on existing topic
	ErrNotLeader          ErrorCode = 0x06 // this broker is not the partition leader
	ErrBackpressure       ErrorCode = 0x07 // broker write queue full
	ErrInvalidFrame       ErrorCode = 0x08 // magic/version/CRC mismatch
	ErrAuthFailed         ErrorCode = 0x09 // authentication failure
	ErrInternal           ErrorCode = 0x0A // unexpected broker error
)

// IsRetryable reports whether the client should retry after receiving this code.
// Permanent errors (unknown topic, message too large) must not be retried — the
// outcome will not change. Transient errors (backpressure, not leader) may resolve.
func (e ErrorCode) IsRetryable() bool {
	switch e {
	case ErrBackpressure, ErrNotLeader, ErrInternal:
		return true
	default:
		return false
	}
}

// String returns a human-readable error name. Used in log lines and ERROR payloads.
func (e ErrorCode) String() string {
	names := map[ErrorCode]string{
		ErrUnknownTopic:      "ERR_UNKNOWN_TOPIC",
		ErrPartitionNotFound: "ERR_PARTITION_NOT_FOUND",
		ErrInvalidOffset:     "ERR_INVALID_OFFSET",
		ErrMessageTooLarge:   "ERR_MESSAGE_TOO_LARGE",
		ErrTopicExists:       "ERR_TOPIC_EXISTS",
		ErrNotLeader:         "ERR_NOT_LEADER",
		ErrBackpressure:      "ERR_BACKPRESSURE",
		ErrInvalidFrame:      "ERR_INVALID_FRAME",
		ErrAuthFailed:        "ERR_AUTH_FAILED",
		ErrInternal:          "ERR_INTERNAL",
	}
	if name, ok := names[e]; ok {
		return name
	}
	return "ERR_UNKNOWN"
}

// ─── Sentinel Offset Values ───────────────────────────────────────────────────
const (
	// OffsetLatest instructs the broker to start at the newest message.
	OffsetLatest int64 = -1

	// OffsetEarliest instructs the broker to start at offset 0.
	OffsetEarliest int64 = -2

	// PartitionAutoAssign instructs the broker to choose the partition.
	PartitionAutoAssign int32 = -1
)

// ─── Sentinel Errors ──────────────────────────────────────────────────────────
// These are Go-level errors returned by the protocol package. They are distinct
// from ErrorCode values which travel over the wire.
var (
	// ErrBadMagic is returned when the first two bytes are not 0x46 0x4D.
	ErrBadMagic = errors.New("protocol: invalid magic bytes")

	// ErrUnsupportedVersion is returned when the version byte is not CurrentVersion.
	ErrUnsupportedVersion = errors.New("protocol: unsupported version")

	// ErrUnknownMessageType is returned when MessageType is not in the dispatch table.
	ErrUnknownMessageType = errors.New("protocol: unknown message type")

	// ErrHeaderChecksumMismatch is returned when the header CRC32 does not match.
	ErrHeaderChecksumMismatch = errors.New("protocol: header checksum mismatch")

	// ErrPayloadTooLarge is returned when PayloadLength exceeds MaxPayloadBytes.
	ErrPayloadTooLarge = errors.New("protocol: payload exceeds maximum size")
)
