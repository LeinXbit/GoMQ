// Package httpapi implements the GoMQ HTTP management control plane.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/network"
	"github.com/LeinXbit/GoMQ/internal/observability"
	"github.com/LeinXbit/GoMQ/internal/version"
)

const maxRequestBodyBytes = 1 << 20

const (
	httpReadHeaderTimeout = 5 * time.Second
	httpReadTimeout       = 10 * time.Second
	httpWriteTimeout      = 10 * time.Second
	httpIdleTimeout       = 60 * time.Second
)

// Server serves the HTTP management API on broker.host:broker.http_port.
type Server struct {
	broker  *broker.Broker
	network *network.Server
	metrics *observability.Metrics
	log     *slog.Logger
	mux     *http.ServeMux

	mu       sync.Mutex
	httpSrv  *http.Server
	ln       net.Listener
	started  bool
	shutting bool
}

// New builds an HTTP API server around the given broker runtime.
func New(b *broker.Broker, netSrv *network.Server, metrics *observability.Metrics, logger *slog.Logger) (*Server, error) {
	if b == nil {
		return nil, errors.New("httpapi: nil broker")
	}
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		broker:  b,
		network: netSrv,
		metrics: metrics,
		log:     logger.With("component", "httpapi"),
		mux:     http.NewServeMux(),
	}
	s.mux.HandleFunc("/api/v1/health", allowMethod(http.MethodGet, s.handleHealth))
	s.mux.HandleFunc("/api/v1/brokers", allowMethod(http.MethodGet, s.handleBrokers))
	s.mux.HandleFunc("/api/v1/topics", s.handleTopics)
	s.mux.HandleFunc("/api/v1/topics/{name}", allowMethod(http.MethodGet, s.handleGetTopic))
	s.mux.HandleFunc("/api/v1/consumers", allowMethod(http.MethodGet, s.handleConsumers))
	s.mux.HandleFunc("/api/v1/metrics", allowMethod(http.MethodGet, s.handleMetrics))
	s.mux.HandleFunc("/", handleNotFound)
	return s, nil
}

func (s *Server) handleTopics(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.handleListTopics(w, r)
	case http.MethodPost:
		s.handleCreateTopic(w, r)
	default:
		writeMethodNotAllowed(w, r, "GET, POST")
	}
}

func allowMethod(method string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method {
			writeMethodNotAllowed(w, r, method)
			return
		}
		next(w, r)
	}
}

func writeMethodNotAllowed(w http.ResponseWriter, r *http.Request, allowed string) {
	w.Header().Set("Allow", allowed)
	writeError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED",
		fmt.Sprintf("method %s is not allowed (allowed: %s)", r.Method, allowed))
}

func handleNotFound(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotFound, "NOT_FOUND", "endpoint not found")
}

// Handler returns the HTTP handler, useful for in-process tests.
func (s *Server) Handler() http.Handler { return s.mux }

// Start listens on broker.host:broker.http_port and serves the management API.
func (s *Server) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return errors.New("httpapi: server already started")
	}
	if s.shutting {
		return errors.New("httpapi: server already shut down")
	}
	cfg := s.broker.Config()
	addr := net.JoinHostPort(cfg.Broker.Host, strconv.Itoa(cfg.Broker.HTTPPort))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}
	s.ln = ln
	s.httpSrv = srv
	s.started = true
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.log.Error("http api serve failed", "error", err)
		}
	}()
	s.log.Info("http api listening", "addr", ln.Addr().String())
	return nil
}

// Shutdown gracefully stops the HTTP server. It is safe to call repeatedly.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.httpSrv == nil {
		s.mu.Unlock()
		return nil
	}
	srv := s.httpSrv
	s.httpSrv = nil
	s.ln = nil
	s.shutting = true
	s.mu.Unlock()

	err := srv.Shutdown(ctx)
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	if err == nil {
		s.log.Info("http api stopped")
	}
	return err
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

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type errorResponse struct {
	Error errorBody `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorResponse{Error: errorBody{Code: code, Message: message}})
}

type healthResponse struct {
	Status   string `json:"status"`
	BrokerID uint32 `json:"broker_id"`
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	state := s.broker.State()
	if state != broker.StateRunning {
		writeError(w, http.StatusServiceUnavailable, "BROKER_NOT_RUNNING", fmt.Sprintf("broker is %s", state))
		return
	}
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok", BrokerID: s.broker.Config().Broker.ID})
}

type brokerResponse struct {
	BrokerID uint32 `json:"broker_id"`
	Version  string `json:"version"`
	State    string `json:"state"`
	Topics   int    `json:"topics"`
}

func (s *Server) handleBrokers(w http.ResponseWriter, r *http.Request) {
	cfg := s.broker.Config()
	writeJSON(w, http.StatusOK, brokerResponse{
		BrokerID: cfg.Broker.ID,
		Version:  version.Version,
		State:    s.broker.State().String(),
		Topics:   len(s.broker.Topics()),
	})
}

type topicResponse struct {
	Name       string `json:"name"`
	Partitions int32  `json:"partitions"`
	CreatedAt  string `json:"created_at"`
}

func newTopicResponse(t model.Topic) topicResponse {
	return topicResponse{
		Name:       t.Name,
		Partitions: t.PartitionCount,
		CreatedAt:  t.CreatedAt.UTC().Format(time.RFC3339),
	}
}

type topicListResponse struct {
	Topics []topicResponse `json:"topics"`
}

func (s *Server) handleListTopics(w http.ResponseWriter, r *http.Request) {
	topics := s.broker.Topics()
	out := make([]topicResponse, 0, len(topics))
	for _, t := range topics {
		out = append(out, newTopicResponse(t))
	}
	writeJSON(w, http.StatusOK, topicListResponse{Topics: out})
}

func (s *Server) handleGetTopic(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	t, ok := s.broker.Topic(name)
	if !ok {
		writeError(w, http.StatusNotFound, "TOPIC_NOT_FOUND", fmt.Sprintf("topic %q not found", name))
		return
	}
	writeJSON(w, http.StatusOK, newTopicResponse(t.Topic))
}

type createTopicRequest struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
}

func decodeStrictJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return errors.New("request body must contain a single JSON object")
		}
		return err
	}
	return nil
}

func (s *Server) handleCreateTopic(w http.ResponseWriter, r *http.Request) {
	var req createTopicRequest
	if err := decodeStrictJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "invalid request: "+err.Error())
		return
	}
	if err := s.broker.CreateTopic(r.Context(), req.Name, req.Partitions); err != nil {
		switch {
		case errors.Is(err, broker.ErrTopicExists):
			writeError(w, http.StatusConflict, "TOPIC_ALREADY_EXISTS", fmt.Sprintf("topic %q already exists", req.Name))
		case errors.Is(err, model.ErrInvalidTopicName), errors.Is(err, model.ErrInvalidPartitionCount):
			writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		case errors.Is(err, broker.ErrBrokerNotRunning):
			writeError(w, http.StatusServiceUnavailable, "BROKER_NOT_RUNNING", err.Error())
		default:
			s.log.Error("create topic failed", "topic", req.Name, "error", err)
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
		}
		return
	}
	t, ok := s.broker.Topic(req.Name)
	if !ok {
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "topic created but not found")
		return
	}
	writeJSON(w, http.StatusCreated, newTopicResponse(t.Topic))
}

type consumerGroupResponse struct {
	Name    string            `json:"name"`
	Topic   string            `json:"topic"`
	Offsets map[string]uint64 `json:"offsets"`
}

type consumerListResponse struct {
	Groups []consumerGroupResponse `json:"groups"`
}

func (s *Server) handleConsumers(w http.ResponseWriter, r *http.Request) {
	groups := s.broker.ConsumerGroups()
	out := make([]consumerGroupResponse, 0, len(groups))
	for _, g := range groups {
		offsets := make(map[string]uint64, len(g.Offsets))
		for partition, offset := range g.Offsets {
			offsets[strconv.FormatInt(int64(partition), 10)] = offset
		}
		out = append(out, consumerGroupResponse{Name: g.Name, Topic: g.Topic, Offsets: offsets})
	}
	writeJSON(w, http.StatusOK, consumerListResponse{Groups: out})
}

type metricsResponse struct {
	MessagesPublishedTotal int64  `json:"messages_published_total"`
	MessagesConsumedTotal  int64  `json:"messages_consumed_total"`
	PublishFailuresTotal   int64  `json:"publish_failures_total"`
	ConsumeFailuresTotal   int64  `json:"consume_failures_total"`
	RetriesTotal           int64  `json:"retries_total"`
	DLQMessagesTotal       int64  `json:"dlq_messages_total"`
	ActiveConnections      int64  `json:"active_connections"`
	ActiveSessions         int64  `json:"active_sessions"`
	Topics                 int    `json:"topics"`
	Partitions             int    `json:"partitions"`
	StorageBytes           int64  `json:"storage_bytes"`
	ConsumerLag            uint64 `json:"consumer_lag"`
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	snap := s.metrics.Snapshot()
	if s.network != nil {
		snap.ActiveConnections = int64(s.network.ActiveConnections())
		snap.ActiveSessions = int64(s.network.ActiveSessions())
	}
	stats := s.broker.Stats()
	writeJSON(w, http.StatusOK, metricsResponse{
		MessagesPublishedTotal: snap.MessagesPublishedTotal,
		MessagesConsumedTotal:  snap.MessagesConsumedTotal,
		PublishFailuresTotal:   snap.PublishFailuresTotal,
		ConsumeFailuresTotal:   snap.ConsumeFailuresTotal,
		RetriesTotal:           snap.RetriesTotal,
		DLQMessagesTotal:       snap.DLQMessagesTotal,
		ActiveConnections:      snap.ActiveConnections,
		ActiveSessions:         snap.ActiveSessions,
		Topics:                 stats.Topics,
		Partitions:             stats.Partitions,
		StorageBytes:           stats.StorageBytes,
		ConsumerLag:            stats.ConsumerLag,
	})
}
