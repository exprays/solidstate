package server

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/solidstate-db/solidstate/internal/config"
	"github.com/solidstate-db/solidstate/internal/kvstore"
	"github.com/solidstate-db/solidstate/internal/logger"
	"github.com/solidstate-db/solidstate/internal/rack"
)

const (
	// readerBufSize is the per-connection read buffer in bytes.
	readerBufSize = 8 * 1024
	// writerBufSize is the per-connection write buffer in bytes.
	writerBufSize = 8 * 1024
)

// Server is the SolidState RACK TCP server.
// It accepts client connections and dispatches RACK command frames to the KV store.
type Server struct {
	cfg        *config.Server
	log        *logger.Logger
	store      kvstore.KVStore
	dispatcher *Dispatcher

	listener       net.Listener
	activeConns    sync.WaitGroup
	connCount      atomic.Int64
	maxConnections int64

	// done is closed when Shutdown is called.
	done chan struct{}
}

// New constructs a Server. Call Start() to begin accepting connections.
func New(cfg *config.Server, log *logger.Logger, store kvstore.KVStore) *Server {
	return &Server{
		cfg:            cfg,
		log:            log.Named("server"),
		store:          store,
		dispatcher:     NewDispatcher(store),
		maxConnections: int64(cfg.Network.MaxConnections),
		done:           make(chan struct{}),
	}
}

// Start begins listening for TCP connections on the configured bind address.
// It returns once the listener is open; connection handling runs in background goroutines.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.cfg.Network.BindAddr)
	if err != nil {
		return err
	}
	s.listener = ln
	s.log.Info("solidstate listening", zap.String("addr", ln.Addr().String()))
	go s.acceptLoop()
	return nil
}

// Shutdown gracefully stops the server. It closes the listener, waits for all
// in-flight connections to finish, then returns.
func (s *Server) Shutdown() {
	close(s.done)
	if s.listener != nil {
		_ = s.listener.Close()
	}
	s.activeConns.Wait()
	s.log.Info("solidstate shutdown complete")
}

// Addr returns the address the server is listening on, or empty string if not started.
func (s *Server) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// ---- accept loop ---------------------------------------------------------- //

func (s *Server) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.done:
				return // clean shutdown
			default:
				s.log.Error("accept error", zap.Error(err))
				continue
			}
		}

		// Enforce max-connection limit.
		if s.maxConnections > 0 && s.connCount.Load() >= s.maxConnections {
			w := rack.NewWriter(conn, writerBufSize)
			_ = w.WriteAndFlush(rack.NewError(rack.ErrCodeGeneral, "max connections reached").ToValue())
			_ = conn.Close()
			continue
		}

		s.connCount.Add(1)
		s.activeConns.Add(1)
		go s.handleConn(conn)
	}
}

// ---- connection handler --------------------------------------------------- //

func (s *Server) handleConn(conn net.Conn) {
	defer func() {
		_ = conn.Close()
		s.connCount.Add(-1)
		s.activeConns.Done()
	}()

	remote := conn.RemoteAddr().String()
	s.log.Debug("client connected", zap.String("remote", remote))

	r := rack.NewReader(conn, readerBufSize)
	w := rack.NewWriter(conn, writerBufSize)

	for {
		// Apply read deadline to detect idle/dead clients.
		if s.cfg.Network.ReadTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(s.cfg.Network.ReadTimeout))
		}

		cmd, err := r.ReadCommand()
		if err != nil {
			if isClosedErr(err) || errors.Is(err, rack.ErrUnexpectedEOF) {
				s.log.Debug("client disconnected", zap.String("remote", remote))
			} else {
				s.log.Warn("read error", zap.String("remote", remote), zap.Error(err))
				// Send a protocol error back before closing.
				resp := rack.Errorf("ERR protocol error: %s", err.Error())
				_ = w.WriteAndFlush(resp)
			}
			return
		}

		// Apply write deadline before sending response.
		if s.cfg.Network.WriteTimeout > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(s.cfg.Network.WriteTimeout))
		}

		resp := s.dispatcher.Dispatch(cmd)
		if err := w.WriteAndFlush(resp); err != nil {
			s.log.Warn("write error", zap.String("remote", remote), zap.Error(err))
			return
		}
	}
}

// isClosedErr returns true for errors that result from a cleanly closed connection.
func isClosedErr(err error) bool {
	if err == nil {
		return false
	}
	if err == io.EOF || errors.Is(err, io.ErrClosedPipe) {
		return true
	}
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return !netErr.Timeout()
	}
	return false
}
