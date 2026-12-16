//go:build with_utls

package tls

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Miku0139oao/sidera-core/common/dialer"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/ntp"

	utls "github.com/metacubex/utls"
)

var _ ServerConfigCompat = (*RealityServerConfig)(nil)

type RealityServerConfig struct {
	config           *utls.RealityConfig
	handshakeTimeout time.Duration
}

func NewRealityServer(ctx context.Context, logger log.ContextLogger, options option.InboundTLSOptions) (ServerConfig, error) {
	var tlsConfig utls.RealityConfig

	if options.CertificateProvider != nil {
		return nil, E.New("certificate_provider is unavailable in reality")
	}
	//nolint:staticcheck
	if options.ACME != nil && len(options.ACME.Domain) > 0 {
		return nil, E.New("acme is unavailable in reality")
	}
	tlsConfig.Time = ntp.TimeFuncFromContext(ctx)
	if options.ServerName != "" {
		tlsConfig.ServerName = options.ServerName
	}
	if len(options.ALPN) > 0 {
		tlsConfig.NextProtos = append(tlsConfig.NextProtos, options.ALPN...)
	}
	if options.MinVersion != "" {
		minVersion, err := ParseTLSVersion(options.MinVersion)
		if err != nil {
			return nil, E.Cause(err, "parse min_version")
		}
		tlsConfig.MinVersion = minVersion
	}
	if options.MaxVersion != "" {
		maxVersion, err := ParseTLSVersion(options.MaxVersion)
		if err != nil {
			return nil, E.Cause(err, "parse max_version")
		}
		tlsConfig.MaxVersion = maxVersion
	}
	if options.CipherSuites != nil {
	find:
		for _, cipherSuite := range options.CipherSuites {
			for _, tlsCipherSuite := range tls.CipherSuites() {
				if cipherSuite == tlsCipherSuite.Name {
					tlsConfig.CipherSuites = append(tlsConfig.CipherSuites, tlsCipherSuite.ID)
					continue find
				}
			}
			return nil, E.New("unknown cipher_suite: ", cipherSuite)
		}
	}
	if len(options.CurvePreferences) > 0 {
		return nil, E.New("curve preferences is unavailable in reality")
	}
	if len(options.Certificate) > 0 || options.CertificatePath != "" {
		return nil, E.New("certificate is unavailable in reality")
	}
	if tls.ClientAuthType(options.ClientAuthentication) != tls.NoClientCert ||
		len(options.ClientCertificate) > 0 ||
		len(options.ClientCertificatePath) > 0 ||
		len(options.ClientCertificatePublicKeySHA256) > 0 {
		return nil, E.New("client authentication is unavailable in reality")
	}
	if len(options.Key) > 0 || options.KeyPath != "" {
		return nil, E.New("key is unavailable in reality")
	}

	tlsConfig.SessionTicketsDisabled = true
	tlsConfig.Log = func(format string, v ...any) {
		if logger != nil {
			logger.Trace(fmt.Sprintf(format, v...))
		}
	}
	tlsConfig.Type = N.NetworkTCP
	tlsConfig.Dest = options.Reality.Handshake.ServerOptions.Build().String()

	tlsConfig.ServerNames = map[string]bool{options.ServerName: true}
	privateKey, err := base64.RawURLEncoding.DecodeString(options.Reality.PrivateKey)
	if err != nil {
		return nil, E.Cause(err, "decode private key")
	}
	if len(privateKey) != 32 {
		return nil, E.New("invalid private key")
	}
	tlsConfig.PrivateKey = privateKey
	tlsConfig.MinClientVer, err = parseRealityClientVersion(options.Reality.MinClientVersion)
	if err != nil {
		return nil, E.Cause(err, "parse REALITY min_client_version")
	}
	tlsConfig.MaxClientVer, err = parseRealityClientVersion(options.Reality.MaxClientVersion)
	if err != nil {
		return nil, E.Cause(err, "parse REALITY max_client_version")
	}
	tlsConfig.MaxTimeDiff = time.Duration(options.Reality.MaxTimeDifference)

	tlsConfig.ShortIds = make(map[[8]byte]bool)
	if len(options.Reality.ShortID) == 0 {
		tlsConfig.ShortIds[[8]byte{0}] = true
	} else {
		for i, shortIDString := range options.Reality.ShortID {
			var shortID [8]byte
			decodedLen, err := hex.Decode(shortID[:], []byte(shortIDString))
			if err != nil {
				return nil, E.Cause(err, "decode short_id[", i, "]: ", shortIDString)
			}
			if decodedLen > 8 {
				return nil, E.New("invalid short_id[", i, "]: ", shortIDString)
			}
			tlsConfig.ShortIds[shortID] = true
		}
	}

	handshakeDialer, err := dialer.New(ctx, options.Reality.Handshake.DialerOptions, options.Reality.Handshake.ServerIsDomain())
	if err != nil {
		return nil, err
	}
	tlsConfig.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return handshakeDialer.DialContext(ctx, network, M.ParseSocksaddr(addr))
	}

	if options.ECH != nil && options.ECH.Enabled {
		return nil, E.New("Reality is conflict with ECH")
	}
	var handshakeTimeout time.Duration
	if options.HandshakeTimeout > 0 {
		handshakeTimeout = options.HandshakeTimeout.Build()
	} else {
		handshakeTimeout = C.TCPTimeout
	}
	var config ServerConfig = &RealityServerConfig{
		config:           &tlsConfig,
		handshakeTimeout: handshakeTimeout,
	}
	if options.KernelTx || options.KernelRx {
		if !C.IsLinux {
			return nil, E.New("kTLS is only supported on Linux")
		}
		config = &KTlSServerConfig{
			ServerConfig: config,
			logger:       logger,
			kernelTx:     options.KernelTx,
			kernelRx:     options.KernelRx,
		}
	}
	return config, nil
}

func parseRealityClientVersion(version string) ([]byte, error) {
	if version == "" {
		return nil, nil
	}
	parts := strings.Split(version, ".")
	if len(parts) > 3 {
		return nil, E.New("version must contain at most three components")
	}
	parsed := make([]byte, 3)
	for index, part := range parts {
		value, err := strconv.ParseUint(part, 10, 8)
		if err != nil {
			return nil, E.Cause(err, "parse version component ", index)
		}
		parsed[index] = byte(value)
	}
	return parsed, nil
}

func (c *RealityServerConfig) ServerName() string {
	return c.config.ServerName
}

func (c *RealityServerConfig) SetServerName(serverName string) {
	c.config.ServerName = serverName
}

func (c *RealityServerConfig) NextProtos() []string {
	return c.config.NextProtos
}

func (c *RealityServerConfig) SetNextProtos(nextProto []string) {
	c.config.NextProtos = nextProto
}

func (c *RealityServerConfig) HandshakeTimeout() time.Duration {
	return c.handshakeTimeout
}

func (c *RealityServerConfig) SetHandshakeTimeout(timeout time.Duration) {
	c.handshakeTimeout = timeout
}

func (c *RealityServerConfig) STDConfig() (*tls.Config, error) {
	return nil, E.New("unsupported usage for reality")
}

func (c *RealityServerConfig) Client(conn net.Conn) (Conn, error) {
	return ClientHandshake(context.Background(), conn, c)
}

func (c *RealityServerConfig) Start() error {
	return nil
}

func (c *RealityServerConfig) Close() error {
	return nil
}

func (c *RealityServerConfig) Server(conn net.Conn) (Conn, error) {
	return ServerHandshake(context.Background(), conn, c)
}

func (c *RealityServerConfig) ServerHandshake(ctx context.Context, conn net.Conn) (Conn, error) {
	config := c.config.Clone()
	connections := newRealityHandshakeConnections(ctx)
	connections.Track(conn)
	baseDialContext := config.DialContext
	config.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		target, err := baseDialContext(ctx, network, address)
		if err == nil {
			connections.Track(target)
		}
		return target, err
	}

	interruptDone := make(chan struct{})
	stopInterrupt := context.AfterFunc(ctx, func() {
		connections.Interrupt()
		close(interruptDone)
	})
	tlsConn, err := utls.RealityServer(ctx, conn, config)
	if !stopInterrupt() {
		<-interruptDone
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if tlsConn != nil {
			_ = tlsConn.Close()
		}
		return nil, ctxErr
	}
	if err != nil {
		return nil, err
	}
	connections.ClearDeadlines()
	return &realityConnWrapper{Conn: tlsConn}, nil
}

type realityHandshakeConnections struct {
	access      sync.Mutex
	connections []net.Conn
	deadline    time.Time
	interrupted bool
}

func newRealityHandshakeConnections(ctx context.Context) *realityHandshakeConnections {
	connections := new(realityHandshakeConnections)
	connections.deadline, _ = ctx.Deadline()
	return connections
}

func (c *realityHandshakeConnections) Track(conn net.Conn) {
	c.access.Lock()
	c.connections = append(c.connections, conn)
	deadline := c.deadline
	interrupted := c.interrupted
	c.access.Unlock()

	if interrupted {
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
	} else if !deadline.IsZero() {
		_ = conn.SetDeadline(deadline)
	}
}

func (c *realityHandshakeConnections) Interrupt() {
	c.access.Lock()
	c.interrupted = true
	connections := append([]net.Conn(nil), c.connections...)
	c.access.Unlock()

	for _, conn := range connections {
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
	}
}

func (c *realityHandshakeConnections) ClearDeadlines() {
	c.access.Lock()
	if c.deadline.IsZero() {
		c.access.Unlock()
		return
	}
	connections := append([]net.Conn(nil), c.connections...)
	c.access.Unlock()

	for _, conn := range connections {
		_ = conn.SetDeadline(time.Time{})
	}
}

func (c *RealityServerConfig) Clone() Config {
	return &RealityServerConfig{
		config:           c.config.Clone(),
		handshakeTimeout: c.handshakeTimeout,
	}
}

var _ Conn = (*realityConnWrapper)(nil)

type realityConnWrapper struct {
	*utls.Conn
}

func (c *realityConnWrapper) ConnectionState() ConnectionState {
	state := c.Conn.ConnectionState()
	//nolint:staticcheck
	return tls.ConnectionState{
		Version:                     state.Version,
		HandshakeComplete:           state.HandshakeComplete,
		DidResume:                   state.DidResume,
		CipherSuite:                 state.CipherSuite,
		NegotiatedProtocol:          state.NegotiatedProtocol,
		NegotiatedProtocolIsMutual:  state.NegotiatedProtocolIsMutual,
		ServerName:                  state.ServerName,
		PeerCertificates:            state.PeerCertificates,
		VerifiedChains:              state.VerifiedChains,
		SignedCertificateTimestamps: state.SignedCertificateTimestamps,
		OCSPResponse:                state.OCSPResponse,
		TLSUnique:                   state.TLSUnique,
	}
}

func (c *realityConnWrapper) Upstream() any {
	return c.Conn
}

func (c *realityConnWrapper) CloseWrite() error {
	return c.Conn.CloseWrite()
}

func (c *realityConnWrapper) ReaderReplaceable() bool {
	return true
}

func (c *realityConnWrapper) WriterReplaceable() bool {
	return false
}
