package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
)

type ProbeState struct {
	Healthy bool
	Ready   bool
	Details map[string]any
}

type StateProvider interface {
	ProbeState() ProbeState
}

type Server struct {
	addr     string
	mode     string
	provider StateProvider
	logger   zerolog.Logger
	server   *http.Server
}

func New(addr, mode string, provider StateProvider, logger zerolog.Logger) *Server {
	mux := http.NewServeMux()
	s := &Server{
		addr:     addr,
		mode:     mode,
		provider: provider,
		logger:   logger,
		server: &http.Server{
			Addr:              addr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       30 * time.Second,
		},
	}

	mux.HandleFunc("/healthz", s.healthHandler)
	mux.HandleFunc("/readyz", s.readyHandler)
	mux.HandleFunc("/status", s.statusHandler)
	mux.Handle("/metrics", promhttp.Handler())

	return s
}

func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.server.Serve(listener)
	}()

	s.logger.Info().Str("addr", listener.Addr().String()).Msg("http server listening")

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.server.Shutdown(shutdownCtx); err != nil {
			s.logger.Warn().Err(err).Msg("http server shutdown encountered an error")
		}
		err := <-errCh
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func (s *Server) healthHandler(w http.ResponseWriter, _ *http.Request) {
	state := s.provider.ProbeState()
	status := http.StatusOK
	if !state.Healthy {
		status = http.StatusServiceUnavailable
	}
	s.writeProbeResponse(w, status, "health", state)
}

func (s *Server) readyHandler(w http.ResponseWriter, _ *http.Request) {
	state := s.provider.ProbeState()
	status := http.StatusOK
	if !state.Ready {
		status = http.StatusServiceUnavailable
	}
	s.writeProbeResponse(w, status, "ready", state)
}

func (s *Server) statusHandler(w http.ResponseWriter, _ *http.Request) {
	state := s.provider.ProbeState()
	s.writeProbeResponse(w, http.StatusOK, "status", state)
}

func (s *Server) writeProbeResponse(w http.ResponseWriter, status int, probe string, state ProbeState) {
	payload := map[string]any{
		"probe":   probe,
		"mode":    s.mode,
		"healthy": state.Healthy,
		"ready":   state.Ready,
		"details": state.Details,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		s.logger.Error().Err(err).Msg("failed to write probe response")
	}
}
