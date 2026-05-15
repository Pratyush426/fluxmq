// Package producer provides a client library for publishing messages to FluxMQ.
package producer

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/fluxmq/fluxmq/internal/protocol"
)

// Config holds producer settings.
type Config struct {
	BrokerAddress   string
	Topic           string
	BatchSize       int
	LingerMs        int
	MaxMessageBytes int
}

// Producer batches messages and sends them to the broker.
type Producer struct {
	cfg   Config
	conn  net.Conn
	mu    sync.Mutex
	batch [][]byte
}

// NewProducer creates and connects a new producer.
func NewProducer(cfg Config) (*Producer, error) {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.LingerMs <= 0 {
		cfg.LingerMs = 5
	}
	conn, err := net.DialTimeout("tcp", cfg.BrokerAddress, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("producer dial: %w", err)
	}

	p := &Producer{
		cfg:  cfg,
		conn: conn,
	}
	go p.lingerLoop()
	return p, nil
}

// Produce adds a message to the batch. If the batch reaches BatchSize, it flushes.
// [PROD NOTE] A real client would return a Future/Promise here.
func (p *Producer) Produce(key, value []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(key)+len(value) > protocol.MaxMessageBytes {
		return protocol.ErrPayloadTooLarge
	}

	// Wire format: [keyLen:4][key:N][valueLen:4][value:M][timestamp:8]
	msg := make([]byte, 4+len(key)+4+len(value)+8)
	var tmp [8]byte
	binary.BigEndian.PutUint32(tmp[:4], uint32(len(key)))
	copy(msg[0:4], tmp[:4])
	copy(msg[4:4+len(key)], key)

	binary.BigEndian.PutUint32(tmp[:4], uint32(len(value)))
	copy(msg[4+len(key):8+len(key)], tmp[:4])
	copy(msg[8+len(key):8+len(key)+len(value)], value)
	// Timestamp is 0 (broker assigns). The last 8 bytes are already 0.

	p.batch = append(p.batch, msg)
	if len(p.batch) >= p.cfg.BatchSize {
		return p.flushLocked()
	}
	return nil
}

func (p *Producer) lingerLoop() {
	ticker := time.NewTicker(time.Duration(p.cfg.LingerMs) * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		p.mu.Lock()
		if len(p.batch) > 0 {
			_ = p.flushLocked()
		}
		p.mu.Unlock()
	}
}

// flushLocked sends the current batch. mu must be held.
func (p *Producer) flushLocked() error {
	if len(p.batch) == 0 {
		return nil
	}

	var payload bytes.Buffer
	topicName := []byte(p.cfg.Topic)
	binary.Write(&payload, binary.BigEndian, uint16(len(topicName)))
	payload.Write(topicName)
	binary.Write(&payload, binary.BigEndian, int32(protocol.PartitionAutoAssign))
	binary.Write(&payload, binary.BigEndian, uint16(len(p.batch)))

	for _, msg := range p.batch {
		payload.Write(msg)
	}

	err := protocol.WriteFrame(p.conn, protocol.Header{
		Version:       protocol.CurrentVersion,
		Type:          protocol.TypeProduce,
		CorrelationID: 1, // hardcoded for simple sync client
	}, payload.Bytes())

	if err != nil {
		return err
	}

	frame, err := protocol.ReadFrame(p.conn)
	if err != nil {
		return err
	}
	if frame.Header.Type == protocol.TypeError {
		code, msg, _ := protocol.DecodeErrorPayload(frame.Payload)
		return fmt.Errorf("broker error: %s - %s", code, msg)
	}

	p.batch = p.batch[:0] // clear batch
	return nil
}

// Close flushes the remaining batch and closes the connection.
func (p *Producer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = p.flushLocked()
	return p.conn.Close()
}
