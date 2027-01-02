package route

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/dialer"
	"github.com/Miku0139oao/sidera-core/common/sniff"
	"github.com/Miku0139oao/sidera-core/common/tlsfragment"
	"github.com/Miku0139oao/sidera-core/common/tlsspoof"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/canceler"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/x/list"
)

var _ adapter.ConnectionManager = (*ConnectionManager)(nil)

type ConnectionManager struct {
	logger         logger.ContextLogger
	ctx            context.Context
	cancel         context.CancelCauseFunc
	access         sync.Mutex
	connections    list.List[io.Closer]
	activeRelays   map[*relayLease]struct{}
	operationGroup sync.WaitGroup
	relayGroup     sync.WaitGroup
	closed         bool

	// readPayloadTimeout overrides C.ReadPayloadTimeout for early-connection
	// handshake payload reads and writes when non-zero. Tests use it to keep
	// scheduling delays from expiring the deadline; production leaves it zero.
	readPayloadTimeout time.Duration
}

func NewConnectionManager(logger logger.ContextLogger) *ConnectionManager {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &ConnectionManager{
		logger:       logger,
		ctx:          ctx,
		cancel:       cancel,
		activeRelays: make(map[*relayLease]struct{}),
	}
}

func (m *ConnectionManager) Start(stage adapter.StartStage) error {
	return nil
}

func (m *ConnectionManager) Count() int {
	m.access.Lock()
	defer m.access.Unlock()
	return m.connections.Len()
}

func (m *ConnectionManager) CloseAll() {
	m.access.Lock()
	var closers []io.Closer
	for element := m.connections.Front(); element != nil; {
		nextElement := element.Next()
		closers = append(closers, element.Value)
		m.connections.Remove(element)
		element = nextElement
	}
	m.access.Unlock()
	for _, closer := range closers {
		common.Close(closer)
	}
}

func (m *ConnectionManager) Close() error {
	m.access.Lock()
	if m.closed {
		m.access.Unlock()
		return nil
	}
	m.closed = true
	m.cancel(net.ErrClosed)
	var closers []io.Closer
	for element := m.connections.Front(); element != nil; {
		nextElement := element.Next()
		closers = append(closers, element.Value)
		m.connections.Remove(element)
		element = nextElement
	}
	for relay := range m.activeRelays {
		closers = append(closers, relay.closers...)
	}
	m.access.Unlock()
	// Closing may wait for a stalled peer, so the delays must not add up.
	var closeGroup sync.WaitGroup
	for _, closer := range closers {
		closeGroup.Go(func() { common.Close(closer) })
	}
	closeGroup.Wait()
	m.operationGroup.Wait()
	m.relayGroup.Wait()
	return nil
}

func (m *ConnectionManager) TrackConn(conn net.Conn) net.Conn {
	m.access.Lock()
	if m.closed {
		m.access.Unlock()
		_ = conn.Close()
		return conn
	}
	element := m.connections.PushBack(conn)
	m.access.Unlock()
	return &trackedConn{
		Conn:    conn,
		manager: m,
		element: element,
	}
}

func (m *ConnectionManager) TrackPacketConn(conn net.PacketConn) net.PacketConn {
	m.access.Lock()
	if m.closed {
		m.access.Unlock()
		_ = conn.Close()
		return conn
	}
	element := m.connections.PushBack(conn)
	m.access.Unlock()
	return &trackedPacketConn{
		PacketConn: conn,
		manager:    m,
		element:    element,
	}
}

func (m *ConnectionManager) NewConnection(ctx context.Context, this N.Dialer, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	operationCtx, operation, loaded := m.beginOperation(ctx)
	if !loaded {
		N.CloseOnHandshakeFailure(conn, onClose, net.ErrClosed)
		return
	}
	defer operation.finish()
	ctx = adapter.WithContext(operationCtx, &metadata)
	var (
		remoteConn net.Conn
		err        error
	)
	if len(metadata.DestinationAddresses) > 0 || metadata.Destination.IsIP() {
		remoteConn, err = dialer.DialSerialNetwork(ctx, this, N.NetworkTCP, metadata.Destination, metadata.DestinationAddresses, metadata.NetworkStrategy, metadata.NetworkType, metadata.FallbackNetworkType, metadata.FallbackDelay)
	} else {
		remoteConn, err = this.DialContext(ctx, N.NetworkTCP, metadata.Destination)
	}
	if err != nil {
		var remoteString string
		if len(metadata.DestinationAddresses) > 0 {
			remoteString = "[" + strings.Join(common.Map(metadata.DestinationAddresses, netip.Addr.String), ",") + "]"
		} else {
			remoteString = metadata.Destination.String()
		}
		var dialerString string
		if outbound, isOutbound := this.(adapter.Outbound); isOutbound {
			dialerString = " using outbound/" + outbound.Type() + "[" + outbound.Tag() + "]"
		}
		err = E.Cause(err, "open connection to ", remoteString, dialerString)
		N.CloseOnHandshakeFailure(conn, onClose, err)
		m.logger.ErrorContext(ctx, err)
		return
	}
	err = N.ReportConnHandshakeSuccess(conn, remoteConn)
	if err != nil {
		err = E.Cause(err, "report handshake success")
		remoteConn.Close()
		N.CloseOnHandshakeFailure(conn, onClose, err)
		m.logger.ErrorContext(ctx, err)
		return
	}
	if metadata.TLSFragment || metadata.TLSRecordFragment {
		remoteConn = tf.NewConn(remoteConn, ctx, metadata.TLSFragment, metadata.TLSRecordFragment, metadata.TLSFragmentFallbackDelay)
	}
	if metadata.TLSSpoof != "" {
		spoofConn, spoofErr := tlsspoof.NewConn(remoteConn, metadata.TLSSpoofMethod, metadata.TLSSpoof)
		if spoofErr != nil {
			spoofErr = E.Cause(spoofErr, "tls_spoof setup")
			remoteConn.Close()
			N.CloseOnHandshakeFailure(conn, onClose, spoofErr)
			m.logger.ErrorContext(ctx, spoofErr)
			return
		}
		remoteConn = spoofConn
	}
	var handshakeDone atomic.Bool
	if closed, _ := m.kickWriteHandshake(ctx, remoteConn, conn, false, true, &handshakeDone, onClose); closed {
		return
	}
	waitPayload := !sniff.Skip(&metadata) && !E.IsTimeout(metadata.SniffError)
	closed, sourceEOF := m.kickWriteHandshake(ctx, conn, remoteConn, waitPayload, false, &handshakeDone, onClose)
	if closed {
		return
	}
	relayState := &connectionRelayState{onClose: onClose}
	relay := m.beginRelays(2, conn, remoteConn)
	if relay == nil {
		common.Close(conn, remoteConn)
		if onClose != nil {
			onClose(net.ErrClosed)
		}
		return
	}
	operation.transferTo(relay)
	go func() {
		defer relay.Done()
		if sourceEOF {
			m.finishConnectionCopy(ctx, conn, remoteConn, nil, false, relayState)
		} else {
			m.connectionCopy(ctx, conn, remoteConn, false, relayState)
		}
	}()
	go func() {
		defer relay.Done()
		m.connectionCopy(ctx, remoteConn, conn, true, relayState)
	}()
}

// packetRejectDrainTimeout controls how long a rejected packet connection is
// drained before its failure is reported. It mirrors Xray's DropUDP inactivity
// window and is a variable so tests can shorten it.
var packetRejectDrainTimeout = func() time.Duration {
	return time.Duration(30+rand.IntN(60)) * time.Second
}

// drainRejectedPacketConnection drains the inbound packet connection until it
// stays idle for packetRejectDrainTimeout. An outbound returning
// adapter.ErrPacketConnectionRejected deliberately dropped this flow (for
// example VLESS Vision rejecting UDP/443), and draining first keeps shared
// inbound packet connections from being torn down while the peer is still
// sending packets.
func drainRejectedPacketConnection(ctx context.Context, conn N.PacketConn) {
	timeout := packetRejectDrainTimeout()
	dropCtx, dropConn := canceler.NewPacketConn(ctx, conn, timeout)
	// Cancellation of dropCtx must unblock a pending ReadPacket promptly.
	// Poking the read deadline is not enough: after any packet has been
	// read, canceler.TimeoutPacketConn treats the connection as active and
	// re-arms a fresh full timeout when it sees a timeout error, and its
	// TimerPacketConn fallback has no deadline support at all. Closing conn
	// does not change the outcome because CloseOnHandshakeFailure closes it
	// right after the drain anyway, so the caller's rejection error and the
	// onClose report stay unchanged.
	stop := context.AfterFunc(dropCtx, func() {
		_ = conn.Close()
	})
	defer stop()
	for {
		buffer := buf.NewPacket()
		_, err := dropConn.ReadPacket(buffer)
		buffer.Release()
		if err != nil {
			break
		}
	}
}

func (m *ConnectionManager) NewPacketConnection(ctx context.Context, this N.Dialer, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	operationCtx, operation, loaded := m.beginOperation(ctx)
	if !loaded {
		N.CloseOnHandshakeFailure(conn, onClose, net.ErrClosed)
		return
	}
	defer operation.finish()
	ctx = adapter.WithContext(operationCtx, &metadata)
	var (
		remotePacketConn   net.PacketConn
		remoteConn         net.Conn
		destinationAddress netip.Addr
		err                error
	)
	if metadata.UDPConnect {
		parallelDialer, isParallelDialer := this.(dialer.ParallelInterfaceDialer)
		if len(metadata.DestinationAddresses) > 0 {
			if isParallelDialer {
				remoteConn, err = dialer.DialSerialNetwork(ctx, parallelDialer, N.NetworkUDP, metadata.Destination, metadata.DestinationAddresses, metadata.NetworkStrategy, metadata.NetworkType, metadata.FallbackNetworkType, metadata.FallbackDelay)
			} else {
				remoteConn, err = N.DialSerial(ctx, this, N.NetworkUDP, metadata.Destination, metadata.DestinationAddresses)
			}
		} else if metadata.Destination.IsIP() {
			if isParallelDialer {
				remoteConn, err = dialer.DialSerialNetwork(ctx, parallelDialer, N.NetworkUDP, metadata.Destination, metadata.DestinationAddresses, metadata.NetworkStrategy, metadata.NetworkType, metadata.FallbackNetworkType, metadata.FallbackDelay)
			} else {
				remoteConn, err = this.DialContext(ctx, N.NetworkUDP, metadata.Destination)
			}
		} else {
			remoteConn, err = this.DialContext(ctx, N.NetworkUDP, metadata.Destination)
		}
		if err != nil {
			var remoteString string
			if len(metadata.DestinationAddresses) > 0 {
				remoteString = "[" + strings.Join(common.Map(metadata.DestinationAddresses, netip.Addr.String), ",") + "]"
			} else {
				remoteString = metadata.Destination.String()
			}
			var dialerString string
			if outbound, isOutbound := this.(adapter.Outbound); isOutbound {
				dialerString = " using outbound/" + outbound.Type() + "[" + outbound.Tag() + "]"
			}
			err = E.Cause(err, "open packet connection to ", remoteString, dialerString)
			if errors.Is(err, adapter.ErrPacketConnectionRejected) {
				drainRejectedPacketConnection(ctx, conn)
				N.CloseOnHandshakeFailure(conn, onClose, err)
				m.logger.DebugContext(ctx, err)
				return
			}
			N.CloseOnHandshakeFailure(conn, onClose, err)
			m.logger.ErrorContext(ctx, err)
			return
		}
		remotePacketConn = bufio.NewUnbindPacketConn(remoteConn)
		connRemoteAddr := M.AddrFromNet(remoteConn.RemoteAddr())
		if connRemoteAddr != metadata.Destination.Addr {
			destinationAddress = connRemoteAddr
		}
	} else {
		if len(metadata.DestinationAddresses) > 0 {
			remotePacketConn, destinationAddress, err = dialer.ListenSerialNetworkPacket(ctx, this, metadata.Destination, metadata.DestinationAddresses, metadata.NetworkStrategy, metadata.NetworkType, metadata.FallbackNetworkType, metadata.FallbackDelay)
		} else if packetDialer, withDestination := this.(dialer.PacketDialerWithDestination); withDestination {
			remotePacketConn, destinationAddress, err = packetDialer.ListenPacketWithDestination(ctx, metadata.Destination)
		} else {
			remotePacketConn, err = this.ListenPacket(ctx, metadata.Destination)
		}
		if err != nil {
			var dialerString string
			if outbound, isOutbound := this.(adapter.Outbound); isOutbound {
				dialerString = " using outbound/" + outbound.Type() + "[" + outbound.Tag() + "]"
			}
			err = E.Cause(err, "listen packet connection using ", dialerString)
			if errors.Is(err, adapter.ErrPacketConnectionRejected) {
				drainRejectedPacketConnection(ctx, conn)
				N.CloseOnHandshakeFailure(conn, onClose, err)
				m.logger.DebugContext(ctx, err)
				return
			}
			N.CloseOnHandshakeFailure(conn, onClose, err)
			m.logger.ErrorContext(ctx, err)
			return
		}
	}
	err = N.ReportPacketConnHandshakeSuccess(conn, remotePacketConn)
	if err != nil {
		err = E.Cause(err, "report handshake success")
		remotePacketConn.Close()
		N.CloseOnHandshakeFailure(conn, onClose, err)
		m.logger.ErrorContext(ctx, err)
		return
	}
	if destinationAddress.IsValid() {
		var originDestination M.Socksaddr
		if metadata.RouteOriginalDestination.IsValid() {
			originDestination = metadata.RouteOriginalDestination
		} else {
			originDestination = metadata.Destination
		}
		if natConn, loaded := common.Cast[bufio.NATPacketConn](conn); loaded {
			natConn.UpdateDestination(destinationAddress)
		} else {
			destination := M.SocksaddrFrom(destinationAddress, metadata.Destination.Port)
			if metadata.Destination != destination {
				if metadata.UDPDisableDomainUnmapping {
					remotePacketConn = bufio.NewUnidirectionalNATPacketConn(bufio.NewPacketConn(remotePacketConn), destination, originDestination)
				} else {
					remotePacketConn = bufio.NewNATPacketConn(bufio.NewPacketConn(remotePacketConn), destination, originDestination)
				}
			} else if metadata.RouteOriginalDestination.IsValid() && metadata.RouteOriginalDestination != metadata.Destination {
				remotePacketConn = bufio.NewDestinationNATPacketConn(bufio.NewPacketConn(remotePacketConn), metadata.Destination, metadata.RouteOriginalDestination)
			}
		}
	} else if metadata.RouteOriginalDestination.IsValid() && metadata.RouteOriginalDestination != metadata.Destination {
		remotePacketConn = bufio.NewDestinationNATPacketConn(bufio.NewPacketConn(remotePacketConn), metadata.Destination, metadata.RouteOriginalDestination)
	}
	var udpTimeout time.Duration
	if metadata.UDPTimeout > 0 {
		udpTimeout = metadata.UDPTimeout
	} else {
		protocol := metadata.Protocol
		if protocol == "" {
			protocol = C.PortProtocols[metadata.Destination.Port]
		}
		if protocol != "" {
			udpTimeout = C.ProtocolTimeouts[protocol]
		}
	}
	if udpTimeout > 0 {
		ctx, conn = canceler.NewPacketConn(ctx, conn, udpTimeout)
	}
	destination := bufio.NewPacketConn(remotePacketConn)
	var done atomic.Bool
	relay := m.beginRelays(2, conn, remotePacketConn)
	if relay == nil {
		common.Close(conn, remotePacketConn)
		if onClose != nil {
			onClose(net.ErrClosed)
		}
		return
	}
	operation.transferTo(relay)
	go func() {
		defer relay.Done()
		m.packetConnectionCopy(ctx, conn, destination, false, &done, onClose)
	}()
	go func() {
		defer relay.Done()
		m.packetConnectionCopy(ctx, destination, conn, true, &done, onClose)
	}()
}

// connectionOperation separates setup joining from the lifetime of the context
// retained by dialers and wrappers. Only the setup goroutine calls transferTo
// and finish; transferTo must precede starting the relay goroutines.
type connectionOperation struct {
	manager        *ConnectionManager
	releaseContext func()
	transferred    bool
}

func (o *connectionOperation) transferTo(relay *relayLease) {
	relay.releaseContext = o.releaseContext
	o.transferred = true
}

func (o *connectionOperation) finish() {
	if !o.transferred {
		o.releaseContext()
	}
	o.manager.operationGroup.Done()
}

func (m *ConnectionManager) beginOperation(parent context.Context) (context.Context, *connectionOperation, bool) {
	m.access.Lock()
	if m.closed {
		m.access.Unlock()
		return nil, nil, false
	}
	m.operationGroup.Add(1)
	managerCtx := m.ctx
	m.access.Unlock()

	operationCtx, cancel := context.WithCancelCause(parent)
	stopManager := context.AfterFunc(managerCtx, func() {
		cancel(context.Cause(managerCtx))
	})
	if cause := context.Cause(managerCtx); cause != nil {
		cancel(cause)
	}
	return operationCtx, &connectionOperation{
		manager: m,
		releaseContext: func() {
			stopManager()
			cancel(nil)
		},
	}, true
}

type relayLease struct {
	manager        *ConnectionManager
	closers        []io.Closer
	remaining      atomic.Int32
	releaseContext func()
}

func (m *ConnectionManager) beginRelays(count int, closers ...io.Closer) *relayLease {
	m.access.Lock()
	defer m.access.Unlock()
	if m.closed {
		return nil
	}
	relay := &relayLease{manager: m, closers: closers}
	relay.remaining.Store(int32(count))
	m.activeRelays[relay] = struct{}{}
	m.relayGroup.Add(count)
	return relay
}

func (r *relayLease) Done() {
	if r.remaining.Add(-1) == 0 {
		if r.releaseContext != nil {
			r.releaseContext()
		}
		r.manager.access.Lock()
		delete(r.manager.activeRelays, r)
		r.manager.access.Unlock()
	}
	r.manager.relayGroup.Done()
}

type connectionRelayState struct {
	access          sync.Mutex
	completed       int
	firstErr        error
	firstMeaningful error
	onClose         N.CloseHandlerFunc
}

func (s *connectionRelayState) record(err error) {
	if err == nil {
		return
	}
	s.access.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	if s.firstMeaningful == nil && !E.IsClosedOrCanceled(err) {
		s.firstMeaningful = err
	}
	s.access.Unlock()
}

func (s *connectionRelayState) finish(source net.Conn, destination net.Conn) {
	s.access.Lock()
	s.completed++
	if s.completed != 2 {
		s.access.Unlock()
		return
	}
	err := s.firstMeaningful
	if err == nil {
		err = s.firstErr
	}
	onClose := s.onClose
	s.access.Unlock()
	if onClose != nil {
		onClose(err)
	}
	common.Close(source, destination)
}

func (m *ConnectionManager) connectionCopy(ctx context.Context, source net.Conn, destination net.Conn, direction bool, state *connectionRelayState) {
	_, err := bufio.CopyWithIncreateBuffer(destination, source, bufio.DefaultIncreaseBufferAfter, bufio.DefaultBatchSize)
	m.finishConnectionCopy(ctx, source, destination, err, direction, state)
}

func (m *ConnectionManager) finishConnectionCopy(ctx context.Context, source net.Conn, destination net.Conn, err error, direction bool, state *connectionRelayState) {
	if err != nil {
		state.record(err)
		common.Close(source, destination)
	} else {
		destinationWriter, _ := N.UnwrapCountWriter(destination, nil)
		duplexDst, isDuplex := N.UnwrapWriter(destinationWriter).(N.WriteCloser)
		if isDuplex {
			err = duplexDst.CloseWrite()
			state.record(err)
			if err != nil {
				common.Close(source, destination)
			}
		} else {
			err = destination.Close()
			state.record(err)
		}
	}
	state.finish(source, destination)
	if !direction {
		if err == nil {
			m.logger.DebugContext(ctx, "connection upload finished")
		} else if !E.IsClosedOrCanceled(err) {
			m.logger.ErrorContext(ctx, "connection upload closed: ", err)
		} else {
			m.logger.TraceContext(ctx, "connection upload closed")
		}
	} else {
		if err == nil {
			m.logger.DebugContext(ctx, "connection download finished")
		} else if !E.IsClosedOrCanceled(err) {
			m.logger.ErrorContext(ctx, "connection download closed: ", err)
		} else {
			m.logger.TraceContext(ctx, "connection download closed")
		}
	}
}

// copyPacketExact forwards datagrams with exact 65535-byte boundaries. A UDP
// datagram must be forwarded in full or not at all; the upstream copy fast path
// uses 8/16 KiB pooled buffers and some recvmmsg implementations ignore
// MSG_TRUNC, which can turn a valid large datagram into a corrupt prefix. A
// maximum-size managed buffer keeps packet boundaries exact.
//
// Everything else mirrors bufio.CopyPacket: traffic counters are unwrapped and
// reported, cached packets take the passthrough fast path, early-connection
// handshakes are transferred one datagram at a time, and a write failure on the
// first datagram is reported back to the originating reader.
func copyPacketExact(destination N.PacketWriter, source N.PacketReader) (n int64, err error) {
	const maxUDPPayloadSize = 65535
	originSource := source
	var readCounters, writeCounters []N.CountFunc
	for {
		source, readCounters = N.UnwrapCountPacketReader(source, readCounters)
		destination, writeCounters = N.UnwrapCountPacketWriter(destination, writeCounters)
		if cachedReader, isCached := source.(N.CachedPacketReader); isCached {
			packet := cachedReader.ReadCachedPacket()
			if packet != nil {
				var cachedN int64
				cachedN, err = writeCachedPacketExact(originSource, destination, packet, readCounters, writeCounters, n > 0)
				n += cachedN
				if err != nil {
					return n, err
				}
				continue
			}
		}
		break
	}
	for {
		var copyN int64
		copyN, err = copyPacketExactSession(destination, source, originSource, readCounters, writeCounters, n > 0, maxUDPPayloadSize)
		n += copyN
		if errors.Is(err, N.ErrHandshakeCompleted) {
			source, readCounters = N.UnwrapCountPacketReader(source, readCounters)
			destination, writeCounters = N.UnwrapCountPacketWriter(destination, writeCounters)
			continue
		}
		return n, err
	}
}

func writeCachedPacketExact(originSource N.PacketReader, destination N.PacketWriter, packet *N.PacketBuffer, readCounters []N.CountFunc, writeCounters []N.CountFunc, notFirstTime bool) (n int64, err error) {
	options := N.NewReadWaitOptions(nil, destination)
	buffer := options.Copy(packet.Buffer)
	dataLen := buffer.Len()
	destinationAddress := packet.Destination
	N.PutPacketBuffer(packet)
	err = destination.WritePacket(buffer, destinationAddress)
	if err != nil {
		buffer.Leak()
		if !notFirstTime {
			handshakeErr := N.ReportHandshakeFailure(originSource, err)
			if handshakeErr != nil {
				err = handshakeErr
			}
		}
		return 0, err
	}
	for _, counter := range readCounters {
		counter(int64(dataLen))
	}
	for _, counter := range writeCounters {
		counter(int64(dataLen))
	}
	return int64(dataLen), nil
}

func copyPacketExactSession(destination N.PacketWriter, source N.PacketReader, originSource N.PacketReader, readCounters []N.CountFunc, writeCounters []N.CountFunc, notFirstTime bool, maxUDPPayloadSize int) (n int64, err error) {
	handshake := N.NewPacketHandshakeState(source, destination)
	upgradable := handshake.Upgradable()
	options := N.NewReadWaitOptions(source, destination)
	for {
		buffer := options.NewBufferSize(maxUDPPayloadSize)
		packetDestination, readErr := source.ReadPacket(buffer)
		if readErr != nil {
			buffer.Release()
			return n, readErr
		}
		dataLen := buffer.Len()
		if dataLen > maxUDPPayloadSize {
			buffer.Release()
			return n, E.New("UDP packet exceeds maximum payload size")
		}
		options.PostReturn(buffer)
		if writeErr := destination.WritePacket(buffer, packetDestination); writeErr != nil {
			buffer.Leak()
			if !notFirstTime {
				handshakeErr := N.ReportHandshakeFailure(originSource, writeErr)
				if handshakeErr != nil {
					writeErr = handshakeErr
				}
			}
			return n, writeErr
		}
		n += int64(dataLen)
		for _, counter := range readCounters {
			counter(int64(dataLen))
		}
		for _, counter := range writeCounters {
			counter(int64(dataLen))
		}
		if upgradable {
			if err = handshake.Check(); err != nil {
				return n, err
			}
		}
		notFirstTime = true
	}
}

func (m *ConnectionManager) kickWriteHandshake(ctx context.Context, source net.Conn, destination net.Conn, waitPayload bool, direction bool, done *atomic.Bool, onClose N.CloseHandlerFunc) (bool, bool) {
	if !N.NeedHandshakeForWrite(destination) {
		return false, false
	}
	payloadTimeout := m.readPayloadTimeout
	if payloadTimeout <= 0 {
		payloadTimeout = C.ReadPayloadTimeout
	}
	sourceReader, readCounters := N.UnwrapCountReader(source, nil)
	destinationWriter, writeCounters := N.UnwrapCountWriter(destination, nil)
	var (
		payload   *buf.Buffer
		sourceEOF bool
		err       error
	)
	if cachedReader, ok := sourceReader.(N.CachedReader); ok {
		payload = cachedReader.ReadCached()
	}
	if payload == nil && waitPayload && source.SetReadDeadline(time.Now().Add(payloadTimeout)) == nil {
		sourceReader, readCounters = N.UnwrapCountReader(source, nil)
		payload = buf.NewPacket()
		_, err = payload.ReadOnceFrom(sourceReader)
		_ = source.SetReadDeadline(time.Time{})
		if errors.Is(err, io.EOF) {
			sourceEOF = true
			err = nil
		} else if E.IsTimeout(err) {
			err = nil
		} else if err != nil {
			err = E.Cause(err, "read payload")
		}
		if err != nil || payload.IsEmpty() {
			payload.Release()
			payload = nil
		}
	}
	switch {
	case err != nil:
	case payload != nil:
		dataLen := payload.Len()
		_, err = destinationWriter.Write(payload.Bytes())
		payload.Release()
		if err == nil {
			for _, counter := range readCounters {
				counter(int64(dataLen))
			}
			for _, counter := range writeCounters {
				counter(int64(dataLen))
			}
			return false, sourceEOF
		}
	default:
		_ = destination.SetWriteDeadline(time.Now().Add(payloadTimeout))
		_, err = destinationWriter.Write(nil)
		_ = destination.SetWriteDeadline(time.Time{})
		if err == nil || E.IsMulti(err, os.ErrInvalid, context.DeadlineExceeded, io.EOF) || E.IsTimeout(err) {
			return false, sourceEOF
		}
	}
	if !done.Swap(true) {
		if onClose != nil {
			onClose(err)
		}
	}
	common.Close(source, destination)
	if !direction {
		m.logger.ErrorContext(ctx, "connection upload handshake: ", err)
	} else {
		m.logger.ErrorContext(ctx, "connection download handshake: ", err)
	}
	return true, false
}

func (m *ConnectionManager) packetConnectionCopy(ctx context.Context, source N.PacketReader, destination N.PacketWriter, direction bool, done *atomic.Bool, onClose N.CloseHandlerFunc) {
	_, err := copyPacketExact(destination, source)
	if !direction {
		if err == nil {
			m.logger.DebugContext(ctx, "packet upload finished")
		} else if E.IsClosedOrCanceled(err) {
			m.logger.TraceContext(ctx, "packet upload closed")
		} else {
			m.logger.DebugContext(ctx, "packet upload closed: ", err)
		}
	} else {
		if err == nil {
			m.logger.DebugContext(ctx, "packet download finished")
		} else if E.IsClosedOrCanceled(err) {
			m.logger.TraceContext(ctx, "packet download closed")
		} else {
			m.logger.DebugContext(ctx, "packet download closed: ", err)
		}
	}
	if !done.Swap(true) {
		if onClose != nil {
			onClose(err)
		}
	}
	common.Close(source, destination)
}

type trackedConn struct {
	net.Conn
	manager *ConnectionManager
	element *list.Element[io.Closer]
}

func (c *trackedConn) Close() error {
	c.manager.access.Lock()
	c.manager.connections.Remove(c.element)
	c.manager.access.Unlock()
	return c.Conn.Close()
}

func (c *trackedConn) Upstream() any {
	return c.Conn
}

func (c *trackedConn) ReaderReplaceable() bool {
	return true
}

func (c *trackedConn) WriterReplaceable() bool {
	return true
}

type trackedPacketConn struct {
	net.PacketConn
	manager *ConnectionManager
	element *list.Element[io.Closer]
}

func (c *trackedPacketConn) Close() error {
	c.manager.access.Lock()
	c.manager.connections.Remove(c.element)
	c.manager.access.Unlock()
	return c.PacketConn.Close()
}

func (c *trackedPacketConn) Upstream() any {
	return bufio.NewPacketConn(c.PacketConn)
}

func (c *trackedPacketConn) ReaderReplaceable() bool {
	return true
}

func (c *trackedPacketConn) WriterReplaceable() bool {
	return true
}
