package ocm

import (
	"bytes"
	"context"
	stdTLS "crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/ntp"
	"github.com/sagernet/ws"
	"github.com/sagernet/ws/wsutil"

	"github.com/openai/openai-go/v3/responses"
)

const (
	maxWebSocketMessageBytes   = 32 << 20
	webSocketFirstFrameTimeout = 10 * time.Second
	webSocketIdleTimeout       = 2 * time.Minute
)

// webSocketFrameWriter serializes whole frames. Both proxy directions write to
// each connection: one forwards messages, the other answers control frames, and
// a frame takes more than one write.
type webSocketFrameWriter struct {
	access sync.Mutex
	writer io.Writer
}

func (w *webSocketFrameWriter) writeMessage(state ws.State, opCode ws.OpCode, data []byte) error {
	w.access.Lock()
	defer w.access.Unlock()
	return wsutil.WriteMessage(w.writer, state, opCode, data)
}

func (w *webSocketFrameWriter) writeFrame(frame []byte) error {
	w.access.Lock()
	defer w.access.Unlock()
	_, err := w.writer.Write(frame)
	return err
}

// readBoundedWebSocketData returns the next message read from source. Control
// frames are answered through writer, and reported to onControlFrame.
func readBoundedWebSocketData(source io.Reader, writer *webSocketFrameWriter, state ws.State, onControlFrame func()) ([]byte, ws.OpCode, error) {
	controlHandler := func(header ws.Header, payload io.Reader) error {
		onControlFrame()
		var reply bytes.Buffer
		handleErr := wsutil.ControlHandler{
			DisableSrcCiphering: true,
			Src:                 payload,
			Dst:                 &reply,
			State:               state,
		}.Handle(header)
		if reply.Len() > 0 {
			err := writer.writeFrame(reply.Bytes())
			if err != nil && handleErr == nil {
				return err
			}
		}
		return handleErr
	}
	reader := wsutil.Reader{
		Source:         source,
		State:          state,
		CheckUTF8:      true,
		MaxFrameSize:   maxWebSocketMessageBytes,
		OnIntermediate: controlHandler,
	}
	for {
		header, err := reader.NextFrame()
		if err != nil {
			return nil, 0, err
		}
		if header.OpCode.IsControl() {
			if err = controlHandler(header, &reader); err != nil {
				return nil, 0, err
			}
			continue
		}
		if header.OpCode != ws.OpText && header.OpCode != ws.OpBinary {
			if err = reader.Discard(); err != nil {
				return nil, 0, err
			}
			continue
		}
		data, err := io.ReadAll(io.LimitReader(&reader, maxWebSocketMessageBytes+1))
		if err != nil {
			return nil, 0, err
		}
		if len(data) > maxWebSocketMessageBytes {
			return nil, 0, E.New("websocket message exceeds limit")
		}
		return data, header.OpCode, nil
	}
}

type webSocketSession struct {
	clientConn   net.Conn
	upstreamConn net.Conn
	closeOnce    sync.Once
}

func (s *webSocketSession) Close() {
	s.closeOnce.Do(func() {
		s.clientConn.Close()
		s.upstreamConn.Close()
	})
}

func buildUpstreamWebSocketURL(baseURL string, proxyPath string) string {
	upstreamURL := baseURL
	if strings.HasPrefix(upstreamURL, "https://") {
		upstreamURL = "wss://" + upstreamURL[len("https://"):]
	} else if strings.HasPrefix(upstreamURL, "http://") {
		upstreamURL = "ws://" + upstreamURL[len("http://"):]
	}
	return upstreamURL + proxyPath
}

func isForwardableResponseHeader(key string) bool {
	lowerKey := strings.ToLower(key)
	switch {
	case strings.HasPrefix(lowerKey, "x-codex-"):
		return true
	case strings.HasPrefix(lowerKey, "x-reasoning"):
		return true
	case lowerKey == "openai-model":
		return true
	case strings.Contains(lowerKey, "-secondary-"):
		return true
	default:
		return false
	}
}

func isForwardableWebSocketRequestHeader(key string) bool {
	if isHopByHopHeader(key) {
		return false
	}

	lowerKey := strings.ToLower(key)
	switch {
	case lowerKey == "authorization":
		return false
	case strings.HasPrefix(lowerKey, "sec-websocket-"):
		return false
	default:
		return true
	}
}

func (s *Service) handleWebSocket(w http.ResponseWriter, r *http.Request, proxyPath string, username string) {
	if s.isShuttingDown() {
		writeJSONError(w, r, http.StatusServiceUnavailable, "api_error", "service is shutting down")
		return
	}
	if s.webSocketSlots != nil {
		select {
		case s.webSocketSlots <- struct{}{}:
			defer func() { <-s.webSocketSlots }()
		default:
			writeJSONError(w, r, http.StatusTooManyRequests, "rate_limit_error", "websocket admission limit reached")
			return
		}
	}
	accessToken, err := s.getAccessToken(r.Context())
	if err != nil {
		s.logger.Error("get access token for websocket: ", err)
		writeJSONError(w, r, http.StatusUnauthorized, "authentication_error", "authentication failed")
		return
	}

	upstreamURL := buildUpstreamWebSocketURL(s.getBaseURL(), proxyPath)
	if r.URL.RawQuery != "" {
		upstreamURL += "?" + r.URL.RawQuery
	}

	upstreamHeaders := make(http.Header)
	for key, values := range r.Header {
		if isForwardableWebSocketRequestHeader(key) {
			upstreamHeaders[key] = values
		}
	}
	for key, values := range s.httpHeaders {
		upstreamHeaders.Del(key)
		upstreamHeaders[key] = values
	}
	upstreamHeaders.Set("Authorization", "Bearer "+accessToken)
	if accountID := s.getAccountID(); accountID != "" {
		upstreamHeaders.Set("ChatGPT-Account-Id", accountID)
	}

	upstreamResponseHeaders := make(http.Header)
	upstreamDialer := ws.Dialer{
		NetDial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return s.dialer.DialContext(ctx, network, M.ParseSocksaddr(addr))
		},
		TLSConfig: &stdTLS.Config{
			RootCAs: adapter.RootPoolFromContext(s.ctx),
			Time:    ntp.TimeFuncFromContext(s.ctx),
		},
		Header: ws.HandshakeHeaderHTTP(upstreamHeaders),
		OnHeader: func(key, value []byte) error {
			upstreamResponseHeaders.Add(string(key), string(value))
			return nil
		},
	}

	upstreamConn, upstreamBufferedReader, _, err := upstreamDialer.Dial(r.Context(), upstreamURL)
	if err != nil {
		s.logger.Error("dial upstream websocket: ", err)
		writeJSONError(w, r, http.StatusBadGateway, "api_error", "upstream websocket connection failed")
		return
	}

	weeklyCycleHint := extractWeeklyCycleHint(upstreamResponseHeaders)

	clientResponseHeaders := make(http.Header)
	for key, values := range upstreamResponseHeaders {
		if isForwardableResponseHeader(key) {
			clientResponseHeaders[key] = values
		}
	}

	clientUpgrader := ws.HTTPUpgrader{
		Header: clientResponseHeaders,
	}
	if s.isShuttingDown() {
		upstreamConn.Close()
		writeJSONError(w, r, http.StatusServiceUnavailable, "api_error", "service is shutting down")
		return
	}
	clientConn, _, _, err := clientUpgrader.Upgrade(r, w)
	if err != nil {
		s.logger.Error("upgrade client websocket: ", err)
		upstreamConn.Close()
		return
	}
	session := &webSocketSession{
		clientConn:   clientConn,
		upstreamConn: upstreamConn,
	}
	if !s.registerWebSocketSession(session) {
		session.Close()
		return
	}
	defer s.unregisterWebSocketSession(session)

	var upstreamReader io.Reader = upstreamConn
	if upstreamBufferedReader != nil {
		upstreamReader = upstreamBufferedReader
	}

	_ = clientConn.SetReadDeadline(time.Now().Add(webSocketFirstFrameTimeout))
	_ = upstreamConn.SetReadDeadline(time.Now().Add(webSocketFirstFrameTimeout))
	clientWriter := &webSocketFrameWriter{writer: clientConn}
	upstreamWriter := &webSocketFrameWriter{writer: upstreamConn}
	modelChannel := make(chan string, 1)
	var waitGroup sync.WaitGroup

	waitGroup.Add(2)
	go func() {
		defer waitGroup.Done()
		defer session.Close()
		s.proxyWebSocketClientToUpstream(clientConn, upstreamConn, clientWriter, upstreamWriter, modelChannel)
	}()
	go func() {
		defer waitGroup.Done()
		defer session.Close()
		s.proxyWebSocketUpstreamToClient(upstreamReader, upstreamConn, clientConn, upstreamWriter, clientWriter, modelChannel, username, weeklyCycleHint)
	}()
	waitGroup.Wait()
}

// extendWebSocketIdleDeadlines refreshes the idle read deadline in both
// directions. Traffic in either direction proves the session is alive: an
// upstream response stream is long and one-directional, so arming a deadline
// only on the direction that last produced a frame would tear down healthy
// sessions mid-response. Extending the opposite direction also lets a slow
// first upstream frame be covered by the client's request activity.
func extendWebSocketIdleDeadlines(clientConn net.Conn, upstreamConn net.Conn) {
	deadline := time.Now().Add(webSocketIdleTimeout)
	_ = clientConn.SetReadDeadline(deadline)
	_ = upstreamConn.SetReadDeadline(deadline)
}

func (s *Service) proxyWebSocketClientToUpstream(clientConn net.Conn, upstreamConn net.Conn, clientWriter *webSocketFrameWriter, upstreamWriter *webSocketFrameWriter, modelChannel chan<- string) {
	extendIdleDeadlines := func() { extendWebSocketIdleDeadlines(clientConn, upstreamConn) }
	for {
		data, opCode, err := readBoundedWebSocketData(clientConn, clientWriter, ws.StateServerSide, extendIdleDeadlines)
		if err != nil {
			if !E.IsClosedOrCanceled(err) {
				s.logger.Debug("read client websocket: ", err)
			}
			return
		}
		extendIdleDeadlines()

		if opCode == ws.OpText && s.usageTracker != nil {
			var request struct {
				Type  string `json:"type"`
				Model string `json:"model"`
			}
			if json.Unmarshal(data, &request) == nil && request.Type == "response.create" && request.Model != "" {
				select {
				case modelChannel <- request.Model:
				default:
				}
			}
		}

		err = upstreamWriter.writeMessage(ws.StateClientSide, opCode, data)
		if err != nil {
			if !E.IsClosedOrCanceled(err) {
				s.logger.Debug("write upstream websocket: ", err)
			}
			return
		}
	}
}

func (s *Service) proxyWebSocketUpstreamToClient(upstreamReader io.Reader, upstreamConn net.Conn, clientConn net.Conn, upstreamWriter *webSocketFrameWriter, clientWriter *webSocketFrameWriter, modelChannel <-chan string, username string, weeklyCycleHint *WeeklyCycleHint) {
	extendIdleDeadlines := func() { extendWebSocketIdleDeadlines(clientConn, upstreamConn) }
	var requestModel string
	for {
		data, opCode, err := readBoundedWebSocketData(upstreamReader, upstreamWriter, ws.StateClientSide, extendIdleDeadlines)
		if err != nil {
			if !E.IsClosedOrCanceled(err) {
				s.logger.Debug("read upstream websocket: ", err)
			}
			return
		}
		extendIdleDeadlines()

		if opCode == ws.OpText && s.usageTracker != nil {
			select {
			case model := <-modelChannel:
				requestModel = model
			default:
			}

			var event struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(data, &event) == nil && event.Type == "response.completed" {
				var streamEvent responses.ResponseStreamEventUnion
				if json.Unmarshal(data, &streamEvent) == nil {
					completedEvent := streamEvent.AsResponseCompleted()
					responseModel := string(completedEvent.Response.Model)
					serviceTier := string(completedEvent.Response.ServiceTier)
					inputTokens := completedEvent.Response.Usage.InputTokens
					outputTokens := completedEvent.Response.Usage.OutputTokens
					cachedTokens := completedEvent.Response.Usage.InputTokensDetails.CachedTokens

					if inputTokens > 0 || outputTokens > 0 {
						if responseModel == "" {
							responseModel = requestModel
						}
						if responseModel != "" {
							contextWindow := detectContextWindow(responseModel, serviceTier, inputTokens)
							if usageErr := s.usageTracker.AddUsageWithCycleHint(
								responseModel,
								contextWindow,
								inputTokens,
								outputTokens,
								cachedTokens,
								serviceTier,
								username,
								time.Now(),
								weeklyCycleHint,
							); usageErr != nil {
								s.logger.Warn("record OCM websocket usage: ", usageErr)
							}
						}
					}
				}
			}
		}

		err = clientWriter.writeMessage(ws.StateServerSide, opCode, data)
		if err != nil {
			if !E.IsClosedOrCanceled(err) {
				s.logger.Debug("write client websocket: ", err)
			}
			return
		}
	}
}
