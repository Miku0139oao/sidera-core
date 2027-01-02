package v2rayhttp

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/tls"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	aTLS "github.com/sagernet/sing/common/tls"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

var _ adapter.V2RayServerTransport = (*Server)(nil)

const maxHTTP1EarlyData = 1 << 20

type Server struct {
	ctx                   context.Context
	logger                logger.ContextLogger
	tlsConfig             tls.ServerConfig
	handler               adapter.V2RayServerTransportHandler
	httpServer            *http.Server
	h2Server              *http2.Server
	h2cHandler            http.Handler
	host                  []string
	path                  string
	method                string
	headers               http.Header
	http1EarlyBodyTimeout time.Duration
}

func NewServer(ctx context.Context, logger logger.ContextLogger, options option.V2RayHTTPOptions, tlsConfig tls.ServerConfig, handler adapter.V2RayServerTransportHandler) (*Server, error) {
	server := &Server{
		ctx:       ctx,
		tlsConfig: tlsConfig,
		logger:    logger,
		handler:   handler,
		h2Server: &http2.Server{
			IdleTimeout: time.Duration(options.IdleTimeout),
		},
		host:                  options.Host,
		path:                  options.Path,
		method:                options.Method,
		headers:               options.Headers.Build(),
		http1EarlyBodyTimeout: C.TCPTimeout,
	}
	if !strings.HasPrefix(server.path, "/") {
		server.path = "/" + server.path
	}
	server.httpServer = &http.Server{
		Handler:           server,
		ReadHeaderTimeout: C.TCPTimeout,
		MaxHeaderBytes:    http.DefaultMaxHeaderBytes,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return log.ContextWithNewID(ctx)
		},
	}
	server.h2cHandler = h2c.NewHandler(server, server.h2Server)
	return server, nil
}

func (s *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request.Method == "PRI" && len(request.Header) == 0 && request.URL.Path == "*" && request.Proto == "HTTP/2.0" {
		s.h2cHandler.ServeHTTP(writer, request)
		return
	}
	host := request.Host
	if len(s.host) > 0 && !common.Contains(s.host, host) {
		s.invalidRequest(writer, request, http.StatusBadRequest, E.New("bad host: ", host))
		return
	}
	if !strings.HasPrefix(request.URL.Path, s.path) {
		s.invalidRequest(writer, request, http.StatusNotFound, E.New("bad path: ", request.URL.Path))
		return
	}
	if s.method != "" && request.Method != s.method {
		s.invalidRequest(writer, request, http.StatusNotFound, E.New("bad method: ", request.Method))
		return
	}

	writer.Header().Set("Cache-Control", "no-store")

	for key, values := range s.headers {
		for _, value := range values {
			writer.Header().Set(key, value)
		}
	}

	source := M.ParseSocksaddr(request.RemoteAddr).Unwrap()
	if h, ok := writer.(http.Hijacker); ok {
		var requestBody *buf.Buffer
		defer func() {
			if requestBody != nil {
				requestBody.Release()
			}
		}()
		if request.ContentLength > maxHTTP1EarlyData {
			s.invalidRequest(writer, request, http.StatusRequestEntityTooLarge, E.New("request body is too large"))
			return
		}
		// Only pre-read bodies whose length is known up front. A chunked request
		// body (ContentLength -1) is a tunnel stream that never reaches EOF, so
		// buffering it would block until http1EarlyBodyTimeout and drop the
		// connection. Hijack immediately and forward the body bytes as they arrive.
		if request.ContentLength > 0 && request.Body != nil && request.Body != http.NoBody {
			responseController := http.NewResponseController(writer)
			if err := responseController.SetReadDeadline(time.Now().Add(s.http1EarlyBodyTimeout)); err != nil {
				s.invalidRequest(writer, request, http.StatusRequestTimeout, E.Cause(err, "set request body deadline"))
				return
			}
			requestBodyBytes, readErr := io.ReadAll(io.LimitReader(request.Body, maxHTTP1EarlyData+1))
			clearErr := responseController.SetReadDeadline(time.Time{})
			if readErr != nil {
				s.invalidRequest(writer, request, http.StatusRequestTimeout, E.Cause(readErr, "read request"))
				return
			}
			if clearErr != nil {
				s.invalidRequest(writer, request, 0, E.Cause(clearErr, "clear request body deadline"))
				return
			}
			if len(requestBodyBytes) > maxHTTP1EarlyData {
				s.invalidRequest(writer, request, http.StatusRequestEntityTooLarge, E.New("request body is too large"))
				return
			}
			if len(requestBodyBytes) > 0 {
				requestBody = buf.As(requestBodyBytes)
			}
		}
		if request.ContentLength < 0 {
			// net/http consumes the remaining request body before writing the
			// response when full duplex is off. That body is the tunnel uplink and
			// never ends, so opt into full duplex to hand it over unread.
			if err := http.NewResponseController(writer).EnableFullDuplex(); err != nil {
				s.invalidRequest(writer, request, 0, E.Cause(err, "enable full duplex"))
				return
			}
		}
		writer.WriteHeader(http.StatusOK)
		writer.(http.Flusher).Flush()
		conn, reader, err := h.Hijack()
		if err != nil {
			s.invalidRequest(writer, request, 0, E.Cause(err, "hijack conn"))
			return
		}
		if request.ContentLength < 0 {
			// A chunked tunnel body is de-chunked by net/http through
			// request.Body, while the hijacked reader still contains the raw
			// chunk framing. Hand the tunnel request.Body instead of forwarding
			// those framing bytes as payload. Full duplex was enabled above so
			// net/http has not consumed the body.
			if request.Body != nil {
				conn = &chunkedBodyConn{Conn: conn, reader: request.Body}
			}
		} else if cacheLen := reader.Reader.Buffered(); cacheLen > 0 {
			cache := buf.NewSize(cacheLen)
			_, err = cache.ReadFullFrom(reader.Reader, cacheLen)
			if err != nil {
				cache.Release()
				conn.Close()
				s.invalidRequest(writer, request, 0, E.Cause(err, "read cache"))
				return
			}
			conn = bufio.NewCachedConn(conn, cache)
		}
		if requestBody != nil {
			conn = bufio.NewCachedConn(conn, requestBody)
			requestBody = nil
		}
		s.handler.NewConnectionEx(DupContext(request.Context()), conn, source, M.Socksaddr{}, nil)
	} else {
		writer.WriteHeader(http.StatusOK)
		flusher := writer.(http.Flusher)
		flusher.Flush()
		done := make(chan struct{})
		conn := NewHTTP2Wrapper(&ServerHTTPConn{
			NewHTTPConn(request.Body, writer),
			flusher,
		}, writer)
		s.handler.NewConnectionEx(request.Context(), conn, source, M.Socksaddr{}, N.OnceClose(func(it error) {
			close(done)
		}))
		<-done
		conn.CloseWrapper()
	}
}

func (s *Server) invalidRequest(writer http.ResponseWriter, request *http.Request, statusCode int, err error) {
	if statusCode > 0 {
		writer.WriteHeader(statusCode)
	}
	s.logger.ErrorContext(request.Context(), E.Cause(err, "process connection from ", request.RemoteAddr))
}

func (s *Server) Network() []string {
	return []string{N.NetworkTCP}
}

func (s *Server) Serve(listener net.Listener) error {
	if s.tlsConfig != nil {
		if len(s.tlsConfig.NextProtos()) == 0 {
			s.tlsConfig.SetNextProtos([]string{http2.NextProtoTLS, "http/1.1"})
		} else if !common.Contains(s.tlsConfig.NextProtos(), http2.NextProtoTLS) {
			s.tlsConfig.SetNextProtos(append([]string{http2.NextProtoTLS}, s.tlsConfig.NextProtos()...))
		}
		listener = aTLS.NewListener(listener, s.tlsConfig)
	}
	return s.httpServer.Serve(listener)
}

func (s *Server) ServePacket(listener net.PacketConn) error {
	return os.ErrInvalid
}

func (s *Server) Close() error {
	return common.Close(common.PtrOrNil(s.httpServer))
}

// chunkedBodyConn presents a hijacked HTTP/1.1 connection whose readable side is
// the de-chunked request body, so the tunnel never sees Transfer-Encoding
// framing bytes.
type chunkedBodyConn struct {
	net.Conn
	reader io.Reader
}

func (c *chunkedBodyConn) Read(b []byte) (int, error) {
	return c.reader.Read(b)
}
