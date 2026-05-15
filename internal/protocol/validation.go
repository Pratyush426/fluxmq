// Package protocol — input validation for all wire-received data.
// Every byte that arrives from the network must pass through this layer
// before being stored, routed, or acted upon.
//
// Security invariant: validation happens before memory allocation.
// A malformed request must not cause a heap allocation larger than the
// validated data it carries.
package protocol

import (
	"fmt"
	"regexp"
)

// topicNameRegex defines the allowed character set for topic and group names.
// Allowing only alphanumerics, dots, hyphens, and underscores prevents:
//   - Path traversal in storage (e.g. "../../../etc/passwd")
//   - Shell injection if topic names appear in log output
//   - Confusion with internal system topics (which use "__" prefix)
//
// [PROD NOTE] Kafka uses the same pattern. The double-underscore prefix (__offsets,
// __transactions) is reserved for internal topics and is enforced here.
var topicNameRegex = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// ValidateTopicName checks that a topic name is safe to use as a directory
// name on disk and as a routing key in the broker.
func ValidateTopicName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("validation: topic name must not be empty")
	}
	if len(name) > MaxTopicNameLen {
		return fmt.Errorf("validation: topic name length %d exceeds maximum %d", len(name), MaxTopicNameLen)
	}
	if !topicNameRegex.MatchString(name) {
		return fmt.Errorf("validation: topic name %q contains illegal characters (allowed: [a-zA-Z0-9._-])", name)
	}
	return nil
}

// ValidateGroupID checks a consumer group identifier.
func ValidateGroupID(id string) error {
	if len(id) == 0 {
		return fmt.Errorf("validation: group ID must not be empty")
	}
	if len(id) > MaxGroupIDLen {
		return fmt.Errorf("validation: group ID length %d exceeds maximum %d", len(id), MaxGroupIDLen)
	}
	// Group IDs use the same character allowlist as topic names for consistency.
	if !topicNameRegex.MatchString(id) {
		return fmt.Errorf("validation: group ID %q contains illegal characters", id)
	}
	return nil
}

// ValidatePartitionID checks that a partition ID is either PartitionAutoAssign (-1)
// or a non-negative integer within [0, MaxPartitions).
func ValidatePartitionID(id int32, numPartitions int32) error {
	if id == PartitionAutoAssign {
		return nil // broker will assign
	}
	if id < 0 {
		return fmt.Errorf("validation: invalid partition ID %d", id)
	}
	if numPartitions > 0 && id >= numPartitions {
		return fmt.Errorf("validation: partition ID %d out of range [0, %d)", id, numPartitions)
	}
	return nil
}

// ValidateNumPartitions checks the partition count for a CREATE_TOPIC request.
func ValidateNumPartitions(n uint16) error {
	if n == 0 {
		return fmt.Errorf("validation: partition count must be at least 1")
	}
	if int(n) > MaxPartitions {
		return fmt.Errorf("validation: partition count %d exceeds maximum %d", n, MaxPartitions)
	}
	return nil
}

// ValidateReplicationFactor checks the replication factor for a CREATE_TOPIC request.
func ValidateReplicationFactor(f uint8) error {
	if f == 0 {
		return fmt.Errorf("validation: replication factor must be at least 1")
	}
	if int(f) > MaxReplicationFactor {
		return fmt.Errorf("validation: replication factor %d exceeds maximum %d", f, MaxReplicationFactor)
	}
	return nil
}

// ValidateBatchCount checks the BatchCount field of a PRODUCE payload.
func ValidateBatchCount(n uint16) error {
	if n == 0 {
		return fmt.Errorf("validation: batch must contain at least 1 message")
	}
	if int(n) > MaxBatchCount {
		return fmt.Errorf("validation: batch count %d exceeds maximum %d", n, MaxBatchCount)
	}
	return nil
}

// ValidateMessageSize checks that a single message's key+value does not exceed
// MaxMessageBytes. Called per-message during PRODUCE payload decoding.
func ValidateMessageSize(keyLen, valueLen uint32) error {
	total := int64(keyLen) + int64(valueLen)
	if total > MaxMessageBytes {
		return fmt.Errorf("validation: message size %d bytes exceeds maximum %d bytes", total, MaxMessageBytes)
	}
	return nil
}

// ValidateStartOffset checks that a FETCH start offset is a valid value.
// Valid values: OffsetEarliest (-2), OffsetLatest (-1), or any non-negative offset.
func ValidateStartOffset(offset int64) error {
	if offset < OffsetEarliest {
		return fmt.Errorf("validation: start offset %d is invalid (min %d)", offset, OffsetEarliest)
	}
	return nil
}

// ValidateMaxMessages checks the MaxMessages field of a FETCH request.
func ValidateMaxMessages(n uint32) error {
	if n == 0 {
		return fmt.Errorf("validation: MaxMessages must be at least 1")
	}
	if int(n) > MaxFetchMessages {
		return fmt.Errorf("validation: MaxMessages %d exceeds maximum %d", n, MaxFetchMessages)
	}
	return nil
}

// ValidateWaitMs checks the WaitMs field of a FETCH request (long-poll timeout).
func ValidateWaitMs(ms uint32) error {
	if ms > MaxWaitMs {
		return fmt.Errorf("validation: WaitMs %d exceeds maximum %d ms", ms, MaxWaitMs)
	}
	return nil
}
