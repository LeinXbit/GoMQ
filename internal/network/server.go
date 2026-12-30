// Package network implements the GoMQ TCP data plane server.
package network

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/observability"
	"github.com/LeinXbit/GoMQ/internal/version"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

const (
	handshakeTimeout = 10 * time.Second
	writeTimeout     = 10 * time.Second
)

// Server accepts TCP connections and serves the GoMQ binary protocol.
type Server struct {
	broker       *broker.Broker
	cfg          config.Config
	log          *slog.Logger
	maxFrameSize int

	mu           sync.Mutex
	ln           net.Listener
	nextSession  atomic.Uint64
	conns        map[*conn]struct{}
	sessions     map[string]*conn // ClientID -> active connection (for fencing)
	started      bool
	shuttingDown bool
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup

	metrics *observability.Metrics
}

// NewServer creates a TCP server bound to the broker's configuration.
func NewServer(b *broker.Broker, logger *slog.Logger) (*Server, error) {
	if b == nil {
		return nil, errors.New("network: nil broker")
	}
	if logger == nil {
		logger = slog.Default()
	}
	cfg := b.Config()
	return &Server{
		broker:       b,
		cfg:          cfg,
		log:          logger.With("component", "network", "broker_id", cfg.Broker.ID),
		maxFrameSize: protocol.MaxFrameSize(cfg.Broker.MaxMessageSize),
		conns:        make(map[*conn]struct{}),
		sessions:     make(map[string]*conn),
	}, nil
}

// SetMetrics attaches an optional Prometheus metrics collector. It should be
// called before Start; passing nil disables instrumentation.
func (s *Server) SetMetrics(m *observability.Metrics) {
	s.mu.Lock()
	s.metrics = m
	conns := len(s.conns)
	sessions := len(s.sessions)
	s.mu.Unlock()
	m.SetActiveConnections(conns)
	m.SetActiveSessions(sessions)
}

// Start begins listening on broker.host:broker.port.
func (s *Server) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return errors.New("network: server already started")
	}
	if s.shuttingDown {
		return errors.New("network: server already shut down")
	}
	addr := net.JoinHostPort(s.cfg.Broker.Host, strconv.Itoa(s.cfg.Broker.Port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	s.ln = ln
	s.started = true
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.wg.Add(1)
	go s.acceptLoop(ln)
	s.log.Info("tcp server listening", "addr", ln.Addr().String(), "max_frame_size", s.maxFrameSize, "version", version.Version)
	return nil
}

func (s *Server) isShuttingDown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shuttingDown
}

func (s *Server) beginRequest(cn *conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shuttingDown {
		return false
	}
	cn.inflight++
	return true
}

func (s *Server) endRequest(cn *conn) {
	s.mu.Lock()
	if cn.inflight > 0 {
		cn.inflight--
	}
	s.mu.Unlock()
}

// Shutdown stops accepting new connections, interrupts long-poll FETCHes,
// drains already accepted request handlers, closes idle active connections,
// and waits for all connection goroutines to exit or ctx to expire.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return nil
	}
	s.shuttingDown = true
	ln := s.ln
	s.ln = nil
	if s.cancel != nil {
		// Cancels the server long-poll context; accepted PUBLISH/ACK/NACK
		// handlers use per-connection contexts and continue draining.
		s.cancel()
	}
	closeNow := make([]*conn, 0, len(s.conns))
	for cn := range s.conns {
		if cn.inflight == 0 {
			closeNow = append(closeNow, cn)
		}
	}
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	for _, cn := range closeNow {
		cn.close()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		s.log.Info("tcp server stopped")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Addr returns the listener address, or nil if not started.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// ActiveConnections returns the number of currently tracked connections.
func (s *Server) ActiveConnections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// ActiveSessions returns the number of registered ClientID sessions.
func (s *Server) ActiveSessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions)
}

func (s *Server) acceptLoop(ln net.Listener) {
	defer s.wg.Done()
	for {
		nc, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			shutting := s.shuttingDown
			s.mu.Unlock()
			if shutting || errors.Is(err, net.ErrClosed) {
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			s.log.Error("accept failed", "error", err)
			return
		}

		s.mu.Lock()
		if s.shuttingDown || len(s.conns) >= s.cfg.Broker.MaxConnections {
			s.mu.Unlock()
			_ = nc.Close()
			continue
		}
		cn := newConn(s, nc)
		s.conns[cn] = struct{}{}
		s.metrics.SetActiveConnections(len(s.conns))
		s.wg.Add(1)
		s.mu.Unlock()

		go func() {
			defer s.wg.Done()
			cn.serve()
			cn.close()
			s.removeConn(cn)
			s.broker.ReleaseSession(cn.sessionID)
		}()
	}
}

func (s *Server) removeConn(cn *conn) {
	s.mu.Lock()
	delete(s.conns, cn)
	if cn.clientID != "" && s.sessions[cn.clientID] == cn {
		delete(s.sessions, cn.clientID)
	}
	s.metrics.SetActiveConnections(len(s.conns))
	s.metrics.SetActiveSessions(len(s.sessions))
	s.mu.Unlock()
}

// registerSession binds clientID to cn. If another active connection already
// holds the same ClientID it is fenced (closed) and replaced.
func (s *Server) registerSession(cn *conn, clientID string) (fenced bool) {
	s.mu.Lock()
	old := s.sessions[clientID]
	if old == cn {
		old = nil
	}
	cn.clientID = clientID
	s.sessions[clientID] = cn
	s.metrics.SetActiveSessions(len(s.sessions))
	s.mu.Unlock()
	if old != nil {
		old.close()
		return true
	}
	return false
}
