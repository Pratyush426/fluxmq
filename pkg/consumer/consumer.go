// Package consumer provides a client library for fetching messages from FluxMQ.
package consumer

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
	"time"

	"github.com/fluxmq/fluxmq/internal/protocol"
)

// Config holds consumer settings.
type Config struct {
	BrokerAddress string
	Topic         string
	Partition     int
}

// Consumer fetches messages.
type Consumer struct {
	cfg    Config
	conn   net.Conn
	offset int64
}

// Message represents a consumed record.
type Message struct {
	Offset    uint64
	Timestamp int64
	Key       []byte
	Value     []byte
}

// NewConsumer creates and connects a new consumer.
func NewConsumer(cfg Config) (*Consumer, error) {
	conn, err := net.DialTimeout("tcp", cfg.BrokerAddress, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("consumer dial: %w", err)
	}

	return &Consumer{
		cfg:    cfg,
		conn:   conn,
		offset: protocol.OffsetEarliest,
	}, nil
}

// Poll fetches the next batch of messages. It blocks until messages arrive.
func (c *Consumer) Poll() ([]Message, error) {
	var payload bytes.Buffer
	topicName := []byte(c.cfg.Topic)
	binary.Write(&payload, binary.BigEndian, uint16(len(topicName)))
	payload.Write(topicName)
	binary.Write(&payload, binary.BigEndian, int32(c.cfg.Partition))
	binary.Write(&payload, binary.BigEndian, c.offset)
	binary.Write(&payload, binary.BigEndian, uint32(500))   // MaxMessages
	binary.Write(&payload, binary.BigEndian, uint32(0))     // MaxBytes
	binary.Write(&payload, binary.BigEndian, uint32(10000)) // WaitMs

	err := protocol.WriteFrame(c.conn, protocol.Header{
		Version:       protocol.CurrentVersion,
		Type:          protocol.TypeFetch,
		CorrelationID: 2,
	}, payload.Bytes())
	if err != nil {
		return nil, err
	}

	frame, err := protocol.ReadFrame(c.conn)
	if err != nil {
		return nil, err
	}
	if frame.Header.Type == protocol.TypeError {
		code, msg, _ := protocol.DecodeErrorPayload(frame.Payload)
		return nil, fmt.Errorf("broker error: %s - %s", code, msg)
	}

	p := frame.Payload
	if len(p) < 16 {
		return nil, fmt.Errorf("invalid fetch response payload")
	}

	msgCount := int(binary.BigEndian.Uint32(p[0:4]))
	nextOffset := int64(binary.BigEndian.Uint64(p[4:12]))
	// suggestWait := binary.BigEndian.Uint32(p[12:16])
	pos := 16

	var msgs []Message
	for i := 0; i < msgCount; i++ {
		offset := binary.BigEndian.Uint64(p[pos : pos+8])
		pos += 8
		timestamp := int64(binary.BigEndian.Uint64(p[pos : pos+8]))
		pos += 8
		keyLen := int(binary.BigEndian.Uint32(p[pos : pos+4]))
		pos += 4
		key := p[pos : pos+keyLen]
		pos += keyLen
		valueLen := int(binary.BigEndian.Uint32(p[pos : pos+4]))
		pos += 4
		value := p[pos : pos+valueLen]
		pos += valueLen

		msgs = append(msgs, Message{
			Offset:    offset,
			Timestamp: timestamp,
			Key:       key,
			Value:     value,
		})
	}

	c.offset = nextOffset
	return msgs, nil
}

// Close closes the connection.
func (c *Consumer) Close() error {
	return c.conn.Close()
}
