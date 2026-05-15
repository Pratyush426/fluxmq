// Package broker implements the FluxMQ TCP server and connection lifecycle.
package broker

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/fluxmq/fluxmq/internal/protocol"
)

// ─── Server Configuration ─────────────────────────────────────────────────────

const (
	// defaultMaxConnections is the maximum number of simultaneous TCP connections.
	// Enforced by a semaphore (buffered channel). When full, the broker accepts
	// the connection, sends ERR_BACKPRESSURE, then closes immediately.
	// [PROD NOTE] Real brokers make this configurable per-listener.
	defaultMaxConnections = 10_000

	// defaultHeartbeatInterval is how often the broker expects a HEARTBEAT from
	// the client. If no frame arrives within 3× this interval, connection is dead.
	defaultHeartbeatInterval = 30 * time.Second

	// defaultHeartbeatTimeout is 3 × interval — the connection is declared dead
	// after this much silence. Three missed beats avoids false positives on
	// momentary network hiccups.
	defaultHeartbeatTimeout = 90 * time.Second

	// defaultWriteQueueSize is the number of outbound frames buffered per
	// connection before the writer goroutine applies backpressure.
	// [JUNIOR TRAP] Setting this to 0 makes the channel synchronous — any slow
	// client immediately blocks the handler. Always buffer outbound frames.
	defaultWriteQueueSize = 256

	// defaultShutdownTimeout is the maximum time to wait for in-flight
	// connections to drain during graceful shutdown before force-closing.
	defaultShutdownTimeout = 30 * time.Second
)

// ServerConfig holds all tunable parameters for the TCP server.
// Populated from config files / environment variables in cmd/broker/main.go.
type ServerConfig struct {
	ListenAddr        string        // e.g. ":9092"
	MaxConnections    int           // 0 → defaultMaxConnections
	HeartbeatInterval time.Duration // 0 → defaultHeartbeatInterval
	HeartbeatTimeout  time.Duration // 0 → defaultHeartbeatTimeout
	WriteQueueSize    int           // 0 → defaultWriteQueueSize
	ShutdownTimeout   time.Duration // 0 → defaultShutdownTimeout
}

func (c *ServerConfig) setDefaults() {
	if c.MaxConnections == 0 {
		c.MaxConnections = defaultMaxConnections
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = defaultHeartbeatInterval
	}
	if c.HeartbeatTimeout == 0 {
		c.HeartbeatTimeout = defaultHeartbeatTimeout
	}
	if c.WriteQueueSize == 0 {
		c.WriteQueueSize = defaultWriteQueueSize
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = defaultShutdownTimeout
	}
}

// ─── Server ───────────────────────────────────────────────────────────────────

// Server is the TCP listener and connection manager.
// It owns the accept loop and tracks all active connections for shutdown.
type Server struct {
	cfg      ServerConfig
	handler  *Handler  // routes decoded frames to business logic
	logger   *slog.Logger

	// semaphore enforces MaxConnections. We use a buffered channel of empty
	// structs — the cheapest possible token. Acquiring = send, releasing = recv.
	// [INTERVIEW QUESTION] Why a buffered channel as a semaphore instead of a
	// sync.Mutex? A mutex is binary (locked/unlocked). A buffered channel of
	// size N allows exactly N concurrent holders — perfect for connection limits.
	semaphore chan struct{}

	// wg tracks all active connection goroutines. We Wait() on it during shutdown
	// to ensure every connection has fully cleaned up before we return.
	wg sync.WaitGroup

	// listener is the TCP listener. Stored so Shutdown() can call Close() on it,
	// which causes the Accept() call in the accept loop to return immediately.
	listener net.Listener

	// mu protects listener — accessed from both Serve() and Shutdown().
	mu sync.Mutex
}

// NewServer creates a Server. Call Serve() to start accepting connections.
func NewServer(cfg ServerConfig, h *Handler, logger *slog.Logger) *Server {
	cfg.setDefaults()
	return &Server{
		cfg:       cfg,
		handler:   h,
		logger:    logger.With("component", "server"),
		semaphore: make(chan struct{}, cfg.MaxConnections),
	}
}

// Serve starts the TCP accept loop. It blocks until ctx is cancelled or an
// unrecoverable listen error occurs. Serve returns after all connections drain.
//
// Goroutine model:
//   - Serve() runs the accept loop in the CALLER's goroutine.
//   - Each accepted connection spawns: one reader goroutine + one writer goroutine.
//   - Shutdown() closes the listener → Accept() returns error → loop exits.
//   - wg.Wait() ensures all per-connection goroutines finish before Serve returns.
func (s *Server) Serve(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("server: listen on %s: %w", s.cfg.ListenAddr, err)
	}

	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()

	s.logger.Info("listening", "addr", s.cfg.ListenAddr, "maxConnections", s.cfg.MaxConnections)

	// Background goroutine: cancel the context → close the listener.
	// This breaks the Accept() call below, exiting the loop cleanly.
	// [PROD NOTE] No goroutine leak here — this goroutine exits as soon as
	// ctx.Done() fires OR the function returns (listener already closed).
	go func() {
		<-ctx.Done()
		s.mu.Lock()
		if s.listener != nil {
			_ = s.listener.Close() // error irrelevant — we're shutting down
		}
		s.mu.Unlock()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			// ln.Close() was called (shutdown) — not an error condition.
			// Any error after context cancellation is expected.
			if ctx.Err() != nil {
				s.logger.Info("accept loop stopped (context cancelled)")
				break
			}
			// Transient accept errors (e.g. "too many open files") — log and
			// keep looping. Do NOT return — one bad accept should not kill the
			// whole server.
			// [PROD NOTE] Add a short sleep here to avoid a tight error loop
			// on persistent OS-level errors (file descriptor exhaustion).
			s.logger.Warn("accept error", "err", err)
			time.Sleep(5 * time.Millisecond)
			continue
		}

		// Try to acquire a semaphore token. Non-blocking select: if the channel
		// is full (max connections reached), we tell the client and close.
		select {
		case s.semaphore <- struct{}{}:
			// Token acquired — we have capacity for this connection.
		default:
			// At capacity. Accept the connection (so the client's connect()
			// call succeeds), send ERR_BACKPRESSURE, then close.
			// [JUNIOR TRAP] Refusing to Accept() at the OS level causes the
			// kernel's accept backlog to fill, which silently drops SYN packets
			// for ALL clients — including ones we'd have capacity for later.
			// Always accept, then reject at the application layer.
			s.rejectConnection(conn)
			continue
		}

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() { <-s.semaphore }() // release token when done
			s.handleConnection(ctx, c)
		}(conn)
	}

	// Wait for all connection goroutines to exit before returning.
	// Serve() callers (main.go) wait on this to know cleanup is complete.
	s.logger.Info("draining active connections...")
	s.wg.Wait()
	s.logger.Info("all connections drained, server stopped")
	return nil
}

// rejectConnection accepts a connection only to send ERR_BACKPRESSURE and close.
// This communicates the rejection reason to the client rather than silently dropping.
func (s *Server) rejectConnection(conn net.Conn) {
	defer conn.Close() // [RULE] defer Close() immediately after accepting

	s.logger.Warn("connection limit reached, rejecting",
		"remoteAddr", conn.RemoteAddr().String(),
		"limit", s.cfg.MaxConnections,
	)

	// Write the rejection frame. If this write fails (client already gone),
	// we log and move on — the connection is being closed anyway.
	payload := protocol.BuildErrorPayload(protocol.ErrBackpressure, "broker at connection limit")
	err := protocol.WriteFrame(conn, protocol.Header{
		Version:       protocol.CurrentVersion,
		Type:          protocol.TypeError,
		CorrelationID: 0, // no request to echo — broker-initiated rejection
	}, payload)
	if err != nil {
		s.logger.Debug("failed to send backpressure rejection", "err", err)
	}
}

// ─── Connection Lifecycle ─────────────────────────────────────────────────────

// conn wraps a net.Conn with per-connection state.
type conn struct {
	raw        net.Conn
	remoteAddr string

	// writeQueue carries outbound frames from the handler to the writer goroutine.
	// Buffered to decouple the handler from TCP send speed.
	writeQueue chan []byte

	// closeOnce ensures conn.close() only executes once, even if both the
	// reader and writer goroutine call it concurrently.
	closeOnce sync.Once
}

func newConn(raw net.Conn, queueSize int) *conn {
	return &conn{
		raw:        raw,
		remoteAddr: raw.RemoteAddr().String(),
		writeQueue: make(chan []byte, queueSize),
	}
}

// close shuts down the connection idempotently.
// Closing writeQueue signals the writer goroutine to exit.
// [JUNIOR TRAP] Closing a channel twice panics. sync.Once prevents this.
func (c *conn) close() {
	c.closeOnce.Do(func() {
		c.raw.Close()
		close(c.writeQueue)
	})
}

// handleConnection manages the full lifecycle of one client connection.
// It starts the writer goroutine, validates the protocol, then runs the
// reader loop until the connection closes or ctx is cancelled.
func (s *Server) handleConnection(ctx context.Context, raw net.Conn) {
	c := newConn(raw, s.cfg.WriteQueueSize)
	defer c.close() // always clean up — even on panic recovery below

	log := s.logger.With("remoteAddr", c.remoteAddr)
	log.Info("connection accepted")

	// ── Writer goroutine ─────────────────────────────────────────────────────
	// Drains writeQueue and sends bytes to the client. Runs independently of
	// the reader — a slow client only affects the writer, not the reader loop.
	// [GOROUTINE EXIT CONDITION] Exits when writeQueue is closed (in c.close()).
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for frame := range c.writeQueue { // range exits when channel is closed
			if _, err := c.raw.Write(frame); err != nil {
				log.Warn("write error, closing connection", "err", err)
				c.close() // triggers reader loop exit via deadline
				return
			}
		}
	}()

	// ── Reader loop ───────────────────────────────────────────────────────────
	// Reads frames continuously. Exits on: context cancel, read error,
	// heartbeat timeout, or the connection being closed by the writer.
	heartbeatTimer := time.NewTimer(s.cfg.HeartbeatTimeout)
	defer heartbeatTimer.Stop()

	// Channel to signal context cancellation to the reader loop.
	// [GOROUTINE EXIT CONDITION] The goroutine below exits when ctx.Done() fires.
	go func() {
		<-ctx.Done()
		// Setting a deadline in the past causes any blocked Read() to return
		// immediately with a timeout error — the cleanest way to interrupt
		// a blocked TCP read from outside the goroutine.
		_ = c.raw.SetDeadline(time.Now())
	}()

	for {
		// Update the read deadline on every iteration.
		// This ensures a client that sends 1 byte every 89 seconds (just under
		// the timeout) cannot hold a connection open indefinitely.
		if err := c.raw.SetReadDeadline(time.Now().Add(s.cfg.HeartbeatTimeout)); err != nil {
			log.Warn("failed to set read deadline", "err", err)
			break
		}

		frame, err := protocol.ReadFrame(c.raw)
		if err != nil {
			// Distinguish timeout (heartbeat miss) from hard errors.
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				if ctx.Err() != nil {
					log.Info("connection closed by shutdown")
				} else {
					log.Warn("heartbeat timeout, dropping connection",
						"timeout", s.cfg.HeartbeatTimeout)
				}
			} else {
				log.Info("connection closed", "reason", err)
			}
			break
		}

		// Reset the heartbeat timer on any frame received — not just HEARTBEAT.
		// Any frame proves the client is alive.
		if !heartbeatTimer.Reset(s.cfg.HeartbeatTimeout) {
			// Timer had already fired; drain the channel before resetting.
			select {
			case <-heartbeatTimer.C:
			default:
			}
		}

		// Dispatch HEARTBEAT immediately in the reader loop — no need to go
		// through the handler. Keeps latency minimal for keepalives.
		if frame.Header.Type == protocol.TypeHeartbeat {
			s.sendHeartbeatACK(c, frame.Header.CorrelationID, log)
			continue
		}

		// All other frames go to the handler. The handler writes responses
		// to c.writeQueue (non-blocking from handler's perspective).
		s.handler.Handle(ctx, frame, c, log)
	}

	// Wait for the writer goroutine to finish draining before returning.
	// This ensures we don't destroy the connection while it's mid-write.
	<-writerDone
	log.Info("connection cleaned up")
}

// sendHeartbeatACK enqueues a HEARTBEAT_ACK frame.
// Non-blocking send: if the writeQueue is full (slow client), drop the ACK.
// [PROD NOTE] Dropping a heartbeat ACK is safe — the client will retry.
// Blocking the reader on a full write queue would be worse.
func (s *Server) sendHeartbeatACK(c *conn, correlationID uint32, log *slog.Logger) {
	frame := protocol.EncodeFrame(protocol.Header{
		Version:       protocol.CurrentVersion,
		Type:          protocol.TypeHeartbeatACK,
		CorrelationID: correlationID,
	}, nil)

	select {
	case c.writeQueue <- frame:
		// sent
	default:
		log.Warn("write queue full, dropping heartbeat ACK")
	}
}

// ActiveConnections returns the current number of active connections.
// Used by the metrics and health endpoints.
func (s *Server) ActiveConnections() int {
	return len(s.semaphore)
}
