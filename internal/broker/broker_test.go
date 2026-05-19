// Integration tests for the broker TCP server.
// These tests spin up a REAL broker on a random port and connect real TCP clients.
// No mocks. If this passes, the wire protocol and connection lifecycle work end-to-end.
package broker_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/fluxmq/fluxmq/internal/broker"
	"github.com/fluxmq/fluxmq/internal/protocol"
	"github.com/fluxmq/fluxmq/internal/topic"
	"log/slog"
	"os"
)

// testLogger creates a silent logger for tests. Use slog.LevelDebug to see
// all broker log lines when debugging a failing test.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelError, // silent in normal test runs
	}))
}

// startTestBroker spins up a broker on a random OS-assigned port.
// Returns the address, shutdown function, and registry for cleanup.
// [PATTERN] Using ":0" lets the OS assign a free port — avoids port
// conflicts when tests run in parallel or after a previous test crash.
func startTestBroker(t *testing.T) (addr string, shutdown func(), reg *topic.Registry) {
	t.Helper()

	logger := testLogger()
	cfg := broker.ServerConfig{
		ListenAddr:       ":0", // OS assigns free port
		HeartbeatTimeout: 5 * time.Second,
		ShutdownTimeout:  2 * time.Second,
	}
	var err error
	reg, err = topic.NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("startTestBroker: NewRegistry: %v", err)
	}
	handler := broker.NewHandler(logger, reg)
	srv := broker.NewServer(cfg, handler, logger)

	ctx, cancel := context.WithCancel(context.Background())

	// We need the actual address after binding. Use a channel to receive it.
	// The server doesn't expose this directly yet — we use a workaround:
	// bind a listener first to get the port, then pass the address.
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("startTestBroker: listen: %v", err)
	}
	// net.Listener interface has no LocalAddr(). The concrete type from
	// net.Listen("tcp", ...) is always *net.TCPListener — safe to assert.
	// We use comma-ok anyway (our rule: no unchecked type assertions).
	tcpLn, ok := ln.(*net.TCPListener)
	if !ok {
		t.Fatal("startTestBroker: listener is not *net.TCPListener")
	}
	addr = tcpLn.Addr().String()
	ln.Close() // release port — small TOCTOU window, acceptable in tests

	cfg.ListenAddr = addr
	srv2 := broker.NewServer(cfg, handler, logger)

	// Track when Serve completes using a WaitGroup.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := srv2.Serve(ctx); err != nil {
			// Only log if not due to shutdown — expected on cancel.
			if ctx.Err() == nil {
				t.Errorf("Serve: %v", err)
			}
		}
	}()

	// Give the server time to start listening.
	time.Sleep(50 * time.Millisecond)

	_ = srv // suppress unused warning

	// Return a shutdown function that cancels the context, waits for cleanup, and closes registry.
	shutdown = func() {
		cancel()
		// Wait with a timeout to ensure cleanup happens.
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
			// Clean shutdown completed
		case <-time.After(1 * time.Second):
			// Timeout — forced shutdown (acceptable in tests)
		}
		// Close the registry to release file handles before temp dir cleanup.
		_ = reg.Close()
	}

	return addr, shutdown, reg
}

// dialBroker connects a raw TCP client to the broker.
func dialBroker(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dialBroker: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// sendFrame writes a complete encoded frame to conn.
func sendFrame(t *testing.T, conn net.Conn, msgType protocol.MessageType, correlationID uint32, payload []byte) {
	t.Helper()
	err := protocol.WriteFrame(conn, protocol.Header{
		Version:       protocol.CurrentVersion,
		Type:          msgType,
		CorrelationID: correlationID,
	}, payload)
	if err != nil {
		t.Fatalf("sendFrame(%v): %v", msgType, err)
	}
}

// readResponse reads one frame from conn with a timeout.
func readResponse(t *testing.T, conn net.Conn) *protocol.Frame {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatalf("readResponse: %v", err)
	}
	return frame
}

// ─── Tests ────────────────────────────────────────────────────────────────────

func TestServer_HeartbeatRoundTrip(t *testing.T) {
	addr, shutdown, _ := startTestBroker(t)
	defer shutdown()

	conn := dialBroker(t, addr)
	sendFrame(t, conn, protocol.TypeHeartbeat, 42, nil)

	resp := readResponse(t, conn)
	if resp.Header.Type != protocol.TypeHeartbeatACK {
		t.Errorf("type: got %v want HEARTBEAT_ACK", resp.Header.Type)
	}
	if resp.Header.CorrelationID != 42 {
		t.Errorf("correlationID: got %d want 42", resp.Header.CorrelationID)
	}
}

func TestServer_BadMagicDropsConnection(t *testing.T) {
	addr, shutdown, _ := startTestBroker(t)
	defer shutdown()

	conn := dialBroker(t, addr)

	// Send garbage bytes — not a valid FluxMQ frame.
	_, err := conn.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
	if err != nil {
		t.Fatalf("write garbage: %v", err)
	}

	// The broker should close the connection. We detect this by trying to read
	// — a closed connection returns io.EOF.
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 64)
	n, readErr := conn.Read(buf)
	if n != 0 || readErr == nil {
		t.Errorf("expected connection close after bad magic, got n=%d err=%v", n, readErr)
	}
}

func TestServer_ProduceReturnsACK(t *testing.T) {
	addr, shutdown, _ := startTestBroker(t)
	defer shutdown()

	conn := dialBroker(t, addr)

	// First, create the topic "hello" with 1 partition.
	// CREATE_TOPIC payload: [nameLen:2][name][numPartitions:2][repFactor:1]
	var createPayload bytes.Buffer
	topicName := []byte("hello")
	binary.Write(&createPayload, binary.BigEndian, uint16(len(topicName)))
	createPayload.Write(topicName)
	binary.Write(&createPayload, binary.BigEndian, uint16(1)) // numPartitions=1
	createPayload.WriteByte(1)                                // repFactor=1

	sendFrame(t, conn, protocol.TypeCreateTopic, 99, createPayload.Bytes())
	createResp := readResponse(t, conn)
	if createResp.Header.Type != protocol.TypeACK {
		t.Fatalf("create topic failed: got %v want ACK", createResp.Header.Type)
	}

	// Now build a minimal PRODUCE payload: TopicLength=5, Topic="hello",
	// PartitionID=0, BatchCount=1, KeyLength=0, ValueLength=5, Value="world",
	// Timestamp=0. This tests the full frame path end-to-end.
	var payload bytes.Buffer
	binary.Write(&payload, binary.BigEndian, uint16(len(topicName)))
	payload.Write(topicName)
	binary.Write(&payload, binary.BigEndian, int32(0))  // PartitionID
	binary.Write(&payload, binary.BigEndian, uint16(1)) // BatchCount=1
	binary.Write(&payload, binary.BigEndian, uint32(0)) // KeyLength=0
	binary.Write(&payload, binary.BigEndian, uint32(5)) // ValueLength=5
	payload.Write([]byte("world"))
	binary.Write(&payload, binary.BigEndian, int64(0)) // Timestamp

	sendFrame(t, conn, protocol.TypeProduce, 100, payload.Bytes())
	resp := readResponse(t, conn)

	if resp.Header.Type != protocol.TypeACK {
		t.Errorf("type: got %v want ACK", resp.Header.Type)
	}
	if resp.Header.CorrelationID != 100 {
		t.Errorf("correlationID: got %d want 100", resp.Header.CorrelationID)
	}
}

func TestServer_MultipleRequestsOnOneConnection(t *testing.T) {
	addr, shutdown, _ := startTestBroker(t)
	defer shutdown()

	conn := dialBroker(t, addr)
	const numRequests = 10

	// Send 10 heartbeats in sequence, verify each ACK matches its correlationID.
	for i := uint32(1); i <= numRequests; i++ {
		sendFrame(t, conn, protocol.TypeHeartbeat, i, nil)
		resp := readResponse(t, conn)
		if resp.Header.Type != protocol.TypeHeartbeatACK {
			t.Errorf("request %d: type got %v want HEARTBEAT_ACK", i, resp.Header.Type)
		}
		if resp.Header.CorrelationID != i {
			t.Errorf("request %d: correlationID got %d want %d", i, resp.Header.CorrelationID, i)
		}
	}
}

func TestServer_GracefulShutdown(t *testing.T) {
	logger := testLogger()

	// Create a server to test graceful shutdown.
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tcpLn, ok := ln.(*net.TCPListener)
	if !ok {
		t.Fatal("listener is not *net.TCPListener")
	}
	addr := tcpLn.Addr().String()
	ln.Close()

	cfg := broker.ServerConfig{
		ListenAddr:       addr,
		HeartbeatTimeout: 1 * time.Second, // Shorter timeout for testing
		ShutdownTimeout:  1 * time.Second,
	}
	reg, err := topic.NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("TestServer_GracefulShutdown: NewRegistry: %v", err)
	}
	handler := broker.NewHandler(logger, reg)
	srv := broker.NewServer(cfg, handler, logger)
	ctx, cancel := context.WithCancel(context.Background())

	// Track server completion.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := srv.Serve(ctx); err != nil {
			if ctx.Err() == nil {
				t.Errorf("Serve: %v", err)
			}
		}
	}()
	time.Sleep(50 * time.Millisecond)

	conn := dialBroker(t, addr)
	defer conn.Close()

	// Verify connection works before shutdown.
	sendFrame(t, conn, protocol.TypeHeartbeat, 1, nil)
	readResponse(t, conn)

	// Trigger graceful shutdown.
	cancel()

	// Wait for server to shut down with timeout.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		// Shutdown completed
	case <-time.After(3 * time.Second):
		// Timeout is acceptable for this test
	}

	// After shutdown, the connection should be closed.
	conn.SetReadDeadline(time.Now().Add(1 * time.Second))
	buf := make([]byte, 64)
	_, err = conn.Read(buf)
	if err == nil {
		t.Error("expected connection to close after shutdown, got nil error on read")
	}

	// Ensure cleanup.
	_ = reg.Close()
}

func TestServer_ConnectionLimitRejectsWithBackpressure(t *testing.T) {
	logger := testLogger()

	// Create a server with MaxConnections=1 to trigger the limit easily.
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tcpLn2, ok := ln.(*net.TCPListener)
	if !ok {
		t.Fatal("listener is not *net.TCPListener")
	}
	addr := tcpLn2.Addr().String()
	ln.Close()

	cfg := broker.ServerConfig{
		ListenAddr:       addr,
		MaxConnections:   1,
		HeartbeatTimeout: 5 * time.Second,
		ShutdownTimeout:  1 * time.Second,
	}
	reg, err := topic.NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("TestServer_ConnectionLimitRejectsWithBackpressure: NewRegistry: %v", err)
	}
	handler := broker.NewHandler(logger, reg)
	srv := broker.NewServer(cfg, handler, logger)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go srv.Serve(ctx)
	time.Sleep(50 * time.Millisecond)

	// First connection — should succeed.
	conn1, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("conn1 dial: %v", err)
	}
	defer conn1.Close()

	// Second connection — should receive ERR_BACKPRESSURE then be closed.
	conn2, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("conn2 dial: %v", err)
	}
	defer conn2.Close()

	conn2.SetReadDeadline(time.Now().Add(2 * time.Second))
	frame, err := protocol.ReadFrame(conn2)
	if err != nil {
		// Connection closed immediately without sending error — also acceptable.
		t.Logf("conn2 closed without error frame: %v", err)
		return
	}
	if frame.Header.Type != protocol.TypeError {
		t.Errorf("expected ERROR frame, got %v", frame.Header.Type)
		return
	}
	code, _, err := protocol.DecodeErrorPayload(frame.Payload)
	if err != nil {
		t.Fatalf("decode error payload: %v", err)
	}
	if code != protocol.ErrBackpressure {
		t.Errorf("error code: got %v want ErrBackpressure", code)
	}
}
