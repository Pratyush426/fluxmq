// Package broker — frame dispatch with real storage wired in.
package broker

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"time"

	"github.com/fluxmq/fluxmq/internal/protocol"
	"github.com/fluxmq/fluxmq/internal/topic"
)

// Handler routes decoded frames to business logic.
type Handler struct {
	logger   *slog.Logger
	registry *topic.Registry
	// roundRobin tracks next partition per topic for round-robin assignment.
	// Protected by no lock — single-threaded per topic is fine for Phase 1.
	// Phase 3: replace with atomic or per-topic counter.
	roundRobin map[string]int
}

// NewHandler creates a Handler with the given topic registry.
func NewHandler(logger *slog.Logger, reg *topic.Registry) *Handler {
	return &Handler{
		logger:     logger.With("component", "handler"),
		registry:   reg,
		roundRobin: make(map[string]int),
	}
}

// Handle dispatches a frame to the correct handler and enqueues the response.
func (h *Handler) Handle(ctx context.Context, frame *protocol.Frame, c *conn, log *slog.Logger) {
	log = log.With("type", frame.Header.Type, "correlationID", frame.Header.CorrelationID)

	var (
		responsePayload []byte
		responseType    = protocol.TypeACK
		err             error
	)

	switch frame.Header.Type {
	case protocol.TypeProduce:
		responsePayload, err = h.handleProduce(frame, log)
	case protocol.TypeFetch:
		responsePayload, err = h.handleFetch(frame, log)
	case protocol.TypeCreateTopic:
		responsePayload, err = h.handleCreateTopic(frame, log)
	case protocol.TypeDeleteTopic:
		responsePayload, err = h.handleDeleteTopic(frame, log)
	case protocol.TypeListTopics:
		responsePayload, err = h.handleListTopics(log)
	default:
		// Remaining types (groups, replication) are stubs returning ACK.
		responsePayload = protocol.BuildACKPayload(0)
	}

	if err != nil {
		log.Warn("handler error", "err", err)
		code := protocol.ErrInternal
		if pe, ok := err.(*protocolError); ok {
			code = pe.code
		}
		responseType = protocol.TypeError
		responsePayload = protocol.BuildErrorPayload(code, err.Error())
	}

	encoded := protocol.EncodeFrame(protocol.Header{
		Version:       protocol.CurrentVersion,
		Type:          responseType,
		CorrelationID: frame.Header.CorrelationID,
	}, responsePayload)

	select {
	case c.writeQueue <- encoded:
	default:
		log.Warn("write queue full, dropping response")
		c.close()
	}
}

// ─── PRODUCE ─────────────────────────────────────────────────────────────────

func (h *Handler) handleProduce(frame *protocol.Frame, log *slog.Logger) ([]byte, error) {
	p := frame.Payload
	if len(p) < 2 {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "PRODUCE payload too short")
	}

	// Parse topic name.
	topicLen := binary.BigEndian.Uint16(p[0:2])
	if int(topicLen)+2 > len(p) {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "topic name truncated")
	}
	topicName := string(p[2 : 2+topicLen])
	if err := protocol.ValidateTopicName(topicName); err != nil {
		return nil, newProtoErr(protocol.ErrInvalidFrame, err.Error())
	}
	pos := int(2 + topicLen)

	if pos+6 > len(p) {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "PRODUCE payload truncated after topic")
	}
	partitionID := int(int32(binary.BigEndian.Uint32(p[pos : pos+4])))
	pos += 4
	batchCount := int(binary.BigEndian.Uint16(p[pos : pos+2]))
	pos += 2

	if err := protocol.ValidateBatchCount(uint16(batchCount)); err != nil {
		return nil, newProtoErr(protocol.ErrInvalidFrame, err.Error())
	}

	t := h.registry.GetTopic(topicName)
	if t == nil {
		return nil, newProtoErr(protocol.ErrUnknownTopic, fmt.Sprintf("topic %q not found", topicName))
	}

	// Resolve partition: auto-assign = round-robin.
	if partitionID == int(protocol.PartitionAutoAssign) || partitionID == -1 {
		partitionID = h.roundRobin[topicName] % len(t.Partitions)
		h.roundRobin[topicName] = partitionID + 1
	}
	if partitionID < 0 || partitionID >= len(t.Partitions) {
		return nil, newProtoErr(protocol.ErrPartitionNotFound, fmt.Sprintf("partition %d out of range", partitionID))
	}

	partition := t.Partitions[partitionID]
	now := time.Now().UnixNano()
	var firstOffset uint64

	for i := 0; i < batchCount; i++ {
		if pos+4 > len(p) {
			return nil, newProtoErr(protocol.ErrInvalidFrame, "batch truncated at key length")
		}
		keyLen := int(binary.BigEndian.Uint32(p[pos : pos+4]))
		pos += 4
		if pos+keyLen > len(p) {
			return nil, newProtoErr(protocol.ErrInvalidFrame, "batch truncated in key")
		}
		key := p[pos : pos+keyLen]
		pos += keyLen

		if pos+4 > len(p) {
			return nil, newProtoErr(protocol.ErrInvalidFrame, "batch truncated at value length")
		}
		valueLen := int(binary.BigEndian.Uint32(p[pos : pos+4]))
		pos += 4
		if pos+valueLen > len(p) {
			return nil, newProtoErr(protocol.ErrInvalidFrame, "batch truncated in value")
		}
		value := p[pos : pos+valueLen]
		pos += valueLen

		// Timestamp field (8 bytes) — use wire value if non-zero, else broker time.
		var ts int64
		if pos+8 <= len(p) {
			ts = int64(binary.BigEndian.Uint64(p[pos : pos+8]))
			pos += 8
		}
		if ts == 0 {
			ts = now
		}

		off, err := partition.Log.Append(ts, key, value)
		if err != nil {
			return nil, fmt.Errorf("append to partition %d: %w", partitionID, err)
		}
		if i == 0 {
			firstOffset = off
		}
	}

	log.Info("produced", "topic", topicName, "partition", partitionID,
		"batch", batchCount, "firstOffset", firstOffset)
	return protocol.BuildACKPayload(int64(firstOffset)), nil
}

// ─── FETCH ───────────────────────────────────────────────────────────────────

func (h *Handler) handleFetch(frame *protocol.Frame, log *slog.Logger) ([]byte, error) {
	p := frame.Payload
	if len(p) < 2 {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "FETCH payload too short")
	}
	topicLen := binary.BigEndian.Uint16(p[0:2])
	if int(topicLen)+2 > len(p) {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "topic name truncated")
	}
	topicName := string(p[2 : 2+topicLen])
	pos := int(2 + topicLen)

	if pos+20 > len(p) {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "FETCH payload too short for fields")
	}
	partitionID := int(binary.BigEndian.Uint32(p[pos : pos+4]))
	pos += 4
	startOffset := int64(binary.BigEndian.Uint64(p[pos : pos+8]))
	pos += 8
	maxMessages := int(binary.BigEndian.Uint32(p[pos : pos+4]))
	pos += 4
	// maxBytes and waitMs parsed but not yet used (Phase 2 feature)

	partition, err := h.registry.GetPartition(topicName, partitionID)
	if err != nil {
		return nil, newProtoErr(protocol.ErrUnknownTopic, err.Error())
	}

	// Resolve sentinel offsets.
	if startOffset == int64(protocol.OffsetEarliest) {
		startOffset = int64(partition.Log.OldestOffset())
	} else if startOffset == int64(protocol.OffsetLatest) {
		startOffset = int64(partition.Log.NextOffset())
	}

	if maxMessages == 0 {
		maxMessages = 500
	}

	records, err := partition.Log.ReadBatch(uint64(startOffset), maxMessages)
	if err != nil {
		return nil, fmt.Errorf("fetch partition %d: %w", partitionID, err)
	}

	// Build ACK payload: [msgCount:4][nextOffset:8][suggestWaitMs:4][records...]
	var out []byte
	var tmp [8]byte
	binary.BigEndian.PutUint32(tmp[:4], uint32(len(records)))
	out = append(out, tmp[:4]...)
	nextOffset := startOffset + int64(len(records))
	binary.BigEndian.PutUint64(tmp[:], uint64(nextOffset))
	out = append(out, tmp[:]...)
	suggestWait := uint32(0)
	if len(records) == 0 {
		suggestWait = 100 // suggest 100ms before next poll
	}
	binary.BigEndian.PutUint32(tmp[:4], suggestWait)
	out = append(out, tmp[:4]...)

	for _, rec := range records {
		binary.BigEndian.PutUint64(tmp[:], rec.Offset)
		out = append(out, tmp[:]...)
		binary.BigEndian.PutUint64(tmp[:], uint64(rec.Timestamp))
		out = append(out, tmp[:]...)
		binary.BigEndian.PutUint32(tmp[:4], uint32(len(rec.Key)))
		out = append(out, tmp[:4]...)
		out = append(out, rec.Key...)
		binary.BigEndian.PutUint32(tmp[:4], uint32(len(rec.Value)))
		out = append(out, tmp[:4]...)
		out = append(out, rec.Value...)
	}

	log.Info("fetched", "topic", topicName, "partition", partitionID,
		"count", len(records), "startOffset", startOffset)
	return out, nil
}

// ─── CREATE_TOPIC ─────────────────────────────────────────────────────────────

func (h *Handler) handleCreateTopic(frame *protocol.Frame, log *slog.Logger) ([]byte, error) {
	p := frame.Payload
	if len(p) < 2 {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "CREATE_TOPIC payload too short")
	}
	nameLen := int(binary.BigEndian.Uint16(p[0:2]))
	if 2+nameLen+3 > len(p) {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "CREATE_TOPIC payload truncated")
	}
	name := string(p[2 : 2+nameLen])
	if err := protocol.ValidateTopicName(name); err != nil {
		return nil, newProtoErr(protocol.ErrInvalidFrame, err.Error())
	}
	numPartitions := int(binary.BigEndian.Uint16(p[2+nameLen : 2+nameLen+2]))
	repFactor := int(p[2+nameLen+2])

	if err := protocol.ValidateNumPartitions(uint16(numPartitions)); err != nil {
		return nil, newProtoErr(protocol.ErrInvalidFrame, err.Error())
	}

	if err := h.registry.CreateTopic(name, numPartitions, repFactor); err != nil {
		return nil, newProtoErr(protocol.ErrTopicExists, err.Error())
	}
	log.Info("topic created", "name", name, "partitions", numPartitions)
	return protocol.BuildACKPayload(0), nil
}

// ─── DELETE_TOPIC ─────────────────────────────────────────────────────────────

func (h *Handler) handleDeleteTopic(frame *protocol.Frame, log *slog.Logger) ([]byte, error) {
	p := frame.Payload
	if len(p) < 2 {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "DELETE_TOPIC payload too short")
	}
	nameLen := int(binary.BigEndian.Uint16(p[0:2]))
	if 2+nameLen > len(p) {
		return nil, newProtoErr(protocol.ErrInvalidFrame, "DELETE_TOPIC name truncated")
	}
	name := string(p[2 : 2+nameLen])
	if err := h.registry.DeleteTopic(name); err != nil {
		return nil, newProtoErr(protocol.ErrUnknownTopic, err.Error())
	}
	log.Info("topic deleted", "name", name)
	return protocol.BuildACKPayload(0), nil
}

// ─── LIST_TOPICS ──────────────────────────────────────────────────────────────

func (h *Handler) handleListTopics(log *slog.Logger) ([]byte, error) {
	topics := h.registry.ListTopics()
	var out []byte
	var tmp [2]byte
	binary.BigEndian.PutUint16(tmp[:], uint16(len(topics)))
	out = append(out, tmp[:]...)
	for _, m := range topics {
		nameBytes := []byte(m.Name)
		binary.BigEndian.PutUint16(tmp[:], uint16(len(nameBytes)))
		out = append(out, tmp[:]...)
		out = append(out, nameBytes...)
		binary.BigEndian.PutUint16(tmp[:], uint16(m.NumPartitions))
		out = append(out, tmp[:]...)
		out = append(out, byte(m.ReplicationFactor))
	}
	log.Info("listed topics", "count", len(topics))
	return out, nil
}

// ─── protocolError ────────────────────────────────────────────────────────────

type protocolError struct {
	code    protocol.ErrorCode
	message string
}

func (e *protocolError) Error() string {
	return fmt.Sprintf("%s: %s", e.code, e.message)
}

func newProtoErr(code protocol.ErrorCode, msg string) *protocolError {
	return &protocolError{code: code, message: msg}
}
