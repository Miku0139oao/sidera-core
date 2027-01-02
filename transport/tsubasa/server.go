package tsubasa

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/mlkem"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/pipe"

	"golang.org/x/crypto/hkdf"
)

const (
	defaultServerMTU          = 1452
	defaultServerConnWindow   = 16 << 20
	defaultServerStreamWindow = 8 << 20
	defaultServerIdleTimeout  = 90 * time.Second
	defaultServerMaxSessions  = 64
	serverOutQueueCap         = 2048
	serverMaxSendWindow       = 4096
	serverPacketBufCap        = 2048

	// Clients give up a handshake after five seconds and ping every fifteen.
	serverHandshakeTimeout = 10 * time.Second
	serverEvictIdle        = 45 * time.Second
	serverEvictHandshake   = 2 * time.Second
)

const serverFrameHeadroom = 7

type pooledFrame struct {
	buf    []byte
	refs   atomic.Int32
	framed bool
}

func (pf *pooledFrame) retain() {
	pf.refs.Add(1)
}

func (pf *pooledFrame) release() {
	if pf.refs.Add(-1) == 0 && cap(pf.buf) == serverPacketBufCap {
		pf.framed = false
		pf.buf = pf.buf[:0]
		serverFramePool.Put(pf)
	}
}

func getPooledFrame() *pooledFrame {
	pf := serverFramePool.Get().(*pooledFrame)
	pf.refs.Store(1)
	pf.framed = false
	pf.buf = pf.buf[:0]
	return pf
}

var (
	serverFramePool = sync.Pool{
		New: func() any {
			return &pooledFrame{buf: make([]byte, 0, serverPacketBufCap)}
		},
	}
	serverPacketPool = sync.Pool{
		New: func() any {
			b := make([]byte, serverPacketBufCap)
			return &b
		},
	}
)

// sealAndWrapInto encrypts frame directly into dst (starting at offset 17 when
// mask is active) and applies the obfuscation header/CTR in place — zero extra
// heap allocations and zero intermediate copy between AEAD Seal and obfs wrap.
// randHdr, when len >= 17, supplies the 17-byte CSPRNG header+nonce from a
// per-writeLoop buffered reader so we avoid calling crypto/rand per packet.
func sealAndWrapInto(dst []byte, keys *sessionKeys, mask packetMask, path byte, frame []byte, randHdr []byte) ([]byte, error) {
	if int(path) >= len(keys.next) || len(frame) == 0 || (frame[0]&0x3f == kemFrameType) != keys.kemOnly {
		return nil, errInvalidPacket
	}
	number := keys.next[path].Add(1) - 1
	if number >= numberLimit {
		return nil, errors.New("tsubasa: packet counter exhausted")
	}
	headroom := 0
	if mask.block != nil {
		headroom = 17
	}
	total := headroom + 12 + len(frame) + keys.send.Overhead()
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	out := dst[headroom:]
	binary.BigEndian.PutUint32(out, keys.id)
	binary.BigEndian.PutUint64(out[4:], keys.phase|uint64(path)<<56|number)
	var nonce [12]byte
	copy(nonce[4:], out[4:12])
	keys.send.Seal(out[:12], nonce[:], frame, out[:12])
	if mask.block == nil {
		return out, nil
	}
	if len(randHdr) >= 17 {
		copy(dst[:17], randHdr[:17])
	} else if _, err := rand.Read(dst[:17]); err != nil {
		return nil, err
	}
	if mask.tls {
		dst[0], dst[1], dst[2] = 0x17, 3, 3
		binary.BigEndian.PutUint16(dst[3:], uint16(total-5))
	}
	var iv [aes.BlockSize]byte
	copy(iv[:], dst[5:17])
	cipher.NewCTR(mask.block, iv[:]).XORKeyStream(dst[17:], dst[17:])
	return dst, nil
}

// randChunk refills a per-goroutine 4096-byte CSPRNG buffer once every 240
// packets instead of calling crypto/rand.Read on every single packet.
type randChunk struct {
	buf [4096]byte
	pos int
}

func (r *randChunk) next17() []byte {
	if r.pos+17 > len(r.buf) {
		if _, err := rand.Read(r.buf[:]); err != nil {
			return nil
		}
		r.pos = 0
	}
	out := r.buf[r.pos : r.pos+17]
	r.pos += 17
	return out
}

type ServerConfig struct {
	Password     string
	MTU          int
	FEC          bool
	Obfs         bool
	ObfsPrefix   string
	ConnWindow   uint64
	StreamWindow uint64
	IdleTimeout  time.Duration
	MaxSessions  int

	OnStream func(ctx context.Context, conn net.Conn, target string, source net.Addr)
	OnPacket func(ctx context.Context, conn net.PacketConn, target string, source net.Addr)
}

type Server struct {
	cfg     ServerConfig
	conn    net.PacketConn
	batch   *serverBatchIO
	psk     []byte
	mask    packetMask
	budget  int
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	closeWG sync.WaitGroup

	mu          sync.RWMutex
	sessions    sync.Map // map[uint32]*serverSession
	numSess     atomic.Int64
	seenInitMu  sync.Mutex
	seenInitPub map[[32]byte]time.Time
	closed      bool
}

func NewServer(ctx context.Context, conn net.PacketConn, cfg ServerConfig) (*Server, error) {
	if cfg.Password == "" {
		return nil, errors.New("tsubasa: missing server password")
	}
	if conn == nil {
		return nil, errors.New("tsubasa: missing packet listener")
	}
	if cfg.MTU == 0 {
		cfg.MTU = defaultServerMTU
	}
	if cfg.MTU < 1200 || cfg.MTU > 65507 {
		return nil, errors.New("tsubasa: invalid MTU")
	}
	if cfg.ConnWindow == 0 {
		cfg.ConnWindow = defaultServerConnWindow
	}
	if cfg.StreamWindow == 0 {
		cfg.StreamWindow = defaultServerStreamWindow
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = defaultServerIdleTimeout
	}
	if cfg.MaxSessions <= 0 {
		cfg.MaxSessions = defaultServerMaxSessions
	}
	if cfg.ObfsPrefix == "" {
		cfg.ObfsPrefix = "none"
	}
	if cfg.ObfsPrefix != "none" && cfg.ObfsPrefix != "tls" {
		return nil, errors.New("tsubasa: invalid obfs_prefix")
	}
	if cfg.ObfsPrefix == "tls" && !cfg.Obfs {
		return nil, errors.New("tsubasa: obfs_prefix \"tls\" requires obfs")
	}

	psk := derivePSK(cfg.Password)
	var mask packetMask
	if cfg.Obfs {
		input := make([]byte, 0, len("tsubasa-obfs-v1\x00")+len(psk))
		input = append(input, "tsubasa-obfs-v1\x00"...)
		input = append(input, psk...)
		key := sha256.Sum256(input)
		block, err := aes.NewCipher(key[:])
		if err != nil {
			return nil, err
		}
		mask = packetMask{block: block, tls: cfg.ObfsPrefix == "tls"}
	}

	budget := cfg.MTU - 28 - 7
	if cfg.Obfs {
		budget -= 17
	}
	if budget < 256 {
		return nil, errors.New("tsubasa: MTU too small for stream header")
	}

	sCtx, cancel := context.WithCancel(ctx)
	s := &Server{
		cfg:         cfg,
		conn:        conn,
		batch:       newServerBatchIO(conn),
		psk:         psk,
		mask:        mask,
		budget:      budget,
		ctx:         sCtx,
		cancel:      cancel,
		done:        make(chan struct{}),
		seenInitPub: make(map[[32]byte]time.Time),
	}
	if udp, ok := conn.(interface {
		SetReadBuffer(int) error
		SetWriteBuffer(int) error
	}); ok {
		for size := 16 << 20; size >= 256<<10; size /= 2 {
			if udp.SetReadBuffer(size) == nil {
				break
			}
		}
		for size := 16 << 20; size >= 256<<10; size /= 2 {
			if udp.SetWriteBuffer(size) == nil {
				break
			}
		}
	}
	return s, nil
}

func (s *Server) Start() {
	s.closeWG.Add(2)
	go func() {
		defer s.closeWG.Done()
		s.readLoop()
	}()
	go func() {
		defer s.closeWG.Done()
		s.reapLoop()
	}()
}

func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.cancel()
	close(s.done)
	var sessions []*serverSession
	s.sessions.Range(func(k, v any) bool {
		sessions = append(sessions, v.(*serverSession))
		if s.sessions.CompareAndDelete(k, v) {
			s.numSess.Add(-1)
		}
		return true
	})
	s.mu.Unlock()
	for _, sess := range sessions {
		sess.shutdown(net.ErrClosed)
	}
	err := s.conn.Close()
	s.closeWG.Wait()
	return err
}

func (s *Server) readLoop() {
	if s.batch != nil {
		msgs := s.batch.newReadMsgs()
		for {
			n, err := s.batch.readBatch(msgs)
			if err != nil {
				if n == 0 {
					return
				}
			}
			now := time.Now()
			for i := range n {
				m := &msgs[i]
				if m.N == 0 {
					continue
				}
				pkt := s.mask.unwrap(m.Buffers[0][:m.N])
				if len(pkt) == 0 {
					continue
				}
				s.handleRaw(pkt, m.Addr, now)
			}
			if err != nil {
				return
			}
		}
	}
	buf := make([]byte, 65535)
	for {
		n, addr, err := s.conn.ReadFrom(buf)
		if err != nil {
			return
		}
		if n == 0 {
			continue
		}
		pkt := s.mask.unwrap(buf[:n])
		if len(pkt) == 0 {
			continue
		}
		s.handleRaw(pkt, addr, time.Now())
	}
}

func (s *Server) reapLoop() {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case now := <-t.C:
			var expired []*serverSession
			s.sessions.Range(func(k, v any) bool {
				sess := v.(*serverSession)
				sess.mu.Lock()
				last := sess.lastRecv
				timeout := s.cfg.IdleTimeout
				if !sess.confirmed {
					timeout = min(timeout, serverHandshakeTimeout)
				}
				sess.mu.Unlock()
				if now.Sub(last) > timeout {
					expired = append(expired, sess)
					if s.sessions.CompareAndDelete(k, v) {
						s.numSess.Add(-1)
					}
				}
				return true
			})
			for _, sess := range expired {
				sess.shutdown(os.ErrDeadlineExceeded)
			}
			s.seenInitMu.Lock()
			for k, exp := range s.seenInitPub {
				if now.After(exp) {
					delete(s.seenInitPub, k)
				}
			}
			s.seenInitMu.Unlock()
		}
	}
}

// dropHalfOpen closes the sessions left behind by a client that repeated its
// first handshake packet. It sends every attempt from the same address, and
// uses only the session confirmed first.
func (s *Server) dropHalfOpen(confirmed *serverSession, addr net.Addr) {
	source := addr.String()
	s.sessions.Range(func(_, v any) bool {
		sess := v.(*serverSession)
		if sess == confirmed {
			return true
		}
		sess.mu.Lock()
		drop := !sess.confirmed && sess.pathAddrs[0].String() == source
		sess.mu.Unlock()
		if drop {
			sess.shutdown(net.ErrClosed)
		}
		return true
	})
}

// evictIdleLocked makes room for a new session by removing the one that is
// overdue for the longest time, if its client seems to be gone.
func (s *Server) evictIdleLocked(now time.Time) bool {
	var victim *serverSession
	var longest time.Duration
	s.sessions.Range(func(_, v any) bool {
		sess := v.(*serverSession)
		sess.mu.Lock()
		limit := min(s.cfg.IdleTimeout, serverEvictIdle)
		if !sess.confirmed {
			limit = min(limit, serverEvictHandshake)
		}
		overdue := now.Sub(sess.lastRecv) - limit
		sess.mu.Unlock()
		if overdue > longest {
			victim, longest = sess, overdue
		}
		return true
	})
	if victim == nil {
		return false
	}
	if s.sessions.CompareAndDelete(victim.id, victim) {
		s.numSess.Add(-1)
	}
	go victim.shutdown(os.ErrDeadlineExceeded)
	return true
}

func (s *Server) handleRaw(pkt []byte, addr net.Addr, now time.Time) {
	if len(pkt) >= 128 && binary.BigEndian.Uint32(pkt[:4]) == 0 {
		s.handleInit(pkt, addr, now)
		return
	}
	if len(pkt) < 12+1+16 {
		return
	}
	id := binary.BigEndian.Uint32(pkt[:4])
	if id == 0 {
		return
	}
	v, ok := s.sessions.Load(id)
	if !ok {
		return
	}
	v.(*serverSession).handlePacket(pkt, addr, now)
}

func (s *Server) handleInit(pkt []byte, addr net.Addr, now time.Time) {
	if len(pkt) < 128 {
		return
	}
	clientPub := pkt[4:36]
	nonce := pkt[36:48]
	ciphertext := pkt[48:]
	aead, err := packetAEAD(s.psk, "tsubasa-handshake-v1|", clientPub)
	if err != nil {
		return
	}
	body, err := aead.Open(nil, nonce, ciphertext, clientPub)
	if err != nil || len(body) < 10 {
		return
	}
	ts := int64(binary.BigEndian.Uint64(body[:8]))
	unixNow := now.Unix()
	if ts < unixNow-120 || ts > unixNow+120 {
		return
	}
	var versions []byte
	var offeredCaps uint64
	for fields := body[8:]; len(fields) > 0 && fields[0] != 0; {
		if len(fields) < 2 || len(fields) < 2+int(fields[1]) {
			return
		}
		value := fields[2 : 2+int(fields[1])]
		switch fields[0] {
		case 1:
			versions = value
		case 2:
			var raw [8]byte
			copy(raw[:], value)
			offeredCaps = binary.LittleEndian.Uint64(raw[:])
		}
		fields = fields[2+len(value):]
	}
	if !slices.Contains(versions, wireVersion) {
		return
	}
	serverCapMask := uint64(capKEM | capStreams | capDatagrams)
	caps := offeredCaps & serverCapMask
	if caps&capStreams == 0 {
		return
	}

	var ephKey [32]byte
	copy(ephKey[:], clientPub)
	s.seenInitMu.Lock()
	if exp, dup := s.seenInitPub[ephKey]; dup && now.Before(exp) {
		s.seenInitMu.Unlock()
		return
	}
	if len(s.seenInitPub) >= 4096 {
		for k, exp := range s.seenInitPub {
			if now.After(exp) {
				delete(s.seenInitPub, k)
			}
		}
	}
	if len(s.seenInitPub) < 4096 {
		s.seenInitPub[ephKey] = now.Add(240 * time.Second)
	}
	s.seenInitMu.Unlock()

	serverKey, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return
	}
	peerPub, err := ecdh.X25519().NewPublicKey(clientPub)
	if err != nil {
		return
	}
	shared, err := serverKey.ECDH(peerPub)
	if err != nil {
		return
	}

	var id uint32
	s.mu.Lock()
	if s.closed || int(s.numSess.Load()) >= s.cfg.MaxSessions && !s.evictIdleLocked(now) {
		s.mu.Unlock()
		return
	}
	for range 16 {
		var rawID [4]byte
		if _, err := rand.Read(rawID[:]); err != nil {
			s.mu.Unlock()
			return
		}
		candidate := binary.BigEndian.Uint32(rawID[:])
		if candidate != 0 {
			if _, exists := s.sessions.Load(candidate); !exists {
				id = candidate
				break
			}
		}
	}
	if id == 0 {
		s.mu.Unlock()
		return
	}

	serverPub := serverKey.PublicKey().Bytes()
	transcript := make([]byte, 0, len(clientPub)+len(serverPub)+1)
	transcript = append(transcript, clientPub...)
	transcript = append(transcript, serverPub...)
	respAEAD, err := packetAEAD(s.psk, "tsubasa-handshake-v1|", transcript)
	if err != nil {
		s.mu.Unlock()
		return
	}
	prk := hkdf.Extract(sha256.New, shared, s.psk)
	transcript = append(transcript, wireVersion)
	initial := &sessionKeys{
		id:        id,
		caps:      caps,
		datagrams: caps&capDatagrams != 0,
		kemOnly:   caps&capKEM != 0,
	}
	initial.recv, err = packetAEAD(prk, "tsubasa key c2s v0|", transcript)
	if err != nil {
		s.mu.Unlock()
		return
	}
	initial.send, err = packetAEAD(prk, "tsubasa key s2c v0|", transcript)
	if err != nil {
		s.mu.Unlock()
		return
	}

	sess := newServerSession(s, id, caps, addr, now)
	if caps&capKEM != 0 {
		chain, cerr := expandKey(prk, "tsubasa chain v1|", binary.LittleEndian.AppendUint64(transcript, caps))
		if cerr != nil {
			s.mu.Unlock()
			return
		}
		sess.initialKeys = initial
		sess.kem = &serverKEMState{
			chain:   chain,
			parts:   make([][]byte, keyPieces),
			repairs: make(map[uint32][]byte),
		}
	} else {
		sess.keys = initial
	}
	s.sessions.Store(id, sess)
	s.numSess.Add(1)
	s.mu.Unlock()

	if sess.keys != nil {
		sess.start()
	}

	respSize, err := handshakeSize()
	if err != nil {
		return
	}
	resp := make([]byte, respSize)
	copy(resp[:32], serverPub)
	if _, err := rand.Read(resp[32:44]); err != nil {
		return
	}
	respBody := resp[44 : respSize-respAEAD.Overhead()]
	binary.BigEndian.PutUint64(respBody[:8], uint64(unixNow))
	binary.BigEndian.PutUint32(respBody[8:12], id)
	copy(respBody[12:], []byte{1, 1, wireVersion, 2, 8})
	binary.LittleEndian.PutUint64(respBody[17:25], caps)
	sealed := respAEAD.Seal(resp[:44], resp[32:44], respBody, serverPub)
	wrapped, err := s.mask.wrap(sealed)
	if err != nil {
		return
	}
	_, _ = s.conn.WriteTo(wrapped, addr)
}

type serverKEMState struct {
	chain      []byte
	parts      [][]byte
	repairs    map[uint32][]byte
	have       byte
	done       bool
	cipherPart [][]byte
	pqKeys     *sessionKeys
}

type serverOutgoing struct {
	path  byte
	frame []byte
	pf    *pooledFrame
	addr  net.Addr
}

type serverSession struct {
	server *Server
	id     uint32
	caps   uint64

	mu          sync.Mutex
	initialKeys *sessionKeys
	kem         *serverKEMState
	keys        *sessionKeys
	keysPtr     atomic.Pointer[sessionKeys]
	started     bool
	confirmed   bool // the client has used the final keys
	err         error
	done        chan struct{}
	out         chan serverOutgoing
	outLen      atomic.Int32
	wake        chan struct{}
	waiters     int
	waiterCount atomic.Int32
	paceTimer   *time.Timer
	paceBusy    bool
	closeWG     sync.WaitGroup

	pathAddrs   [16]net.Addr
	pathHighest [16]uint64
	token       uint32
	hasToken    bool
	lastRecv    time.Time

	sender      sender
	receiver    receiver
	pendingAck  int
	ackSince    time.Time
	ackSeq      uint64
	ackEvery    int
	ackDelay    time.Duration
	settleAgain int
	settleAt    time.Time

	flows        map[uint64]*serverStream
	udpFlows     map[uint64]*serverPacketConn
	retired      map[uint64]retiredStream
	finishing    map[uint64]*streamFinish
	sent         uint64
	connMax      uint64
	connLimitSet bool
	consumed     uint64
	lastCredit   uint64
}

func newServerSession(srv *Server, id uint32, caps uint64, addr net.Addr, now time.Time) *serverSession {
	s := &serverSession{
		server:   srv,
		id:       id,
		caps:     caps,
		done:     make(chan struct{}),
		out:      make(chan serverOutgoing, serverOutQueueCap),
		wake:     make(chan struct{}),
		lastRecv: now,
		ackEvery: defaultAckEvery,
		ackDelay: defaultAckDelay,
		flows:    make(map[uint64]*serverStream),
		udpFlows: make(map[uint64]*serverPacketConn),
		connMax:  srv.cfg.ConnWindow,
	}
	s.pathAddrs[0] = addr
	s.sender.initServer(serverMaxSendWindow)
	s.sender.fec = srv.cfg.FEC
	s.sender.fecAlways = srv.cfg.FEC
	s.sender.allocBuf = func(size int) ([]byte, int, any) {
		pf := getPooledFrame()
		if cap(pf.buf) < serverFrameHeadroom+size {
			pf.buf = make([]byte, serverFrameHeadroom+size)
		} else {
			pf.buf = pf.buf[:serverFrameHeadroom+size]
		}
		return pf.buf, serverFrameHeadroom, pf
	}
	s.sender.retainBuf = func(tok any) {
		tok.(*pooledFrame).retain()
	}
	s.sender.releaseBuf = func(tok any) {
		tok.(*pooledFrame).release()
	}
	s.sender.emitBuf = s.emitTokenLocked
	return s
}

func (s *serverSession) start() {
	s.mu.Lock()
	if s.started || s.err != nil {
		s.mu.Unlock()
		return
	}
	if s.keys != nil {
		s.keysPtr.Store(s.keys)
	}
	s.started = true
	s.closeWG.Add(2)
	s.mu.Unlock()
	go func() {
		defer s.closeWG.Done()
		s.writeLoop()
	}()
	go func() {
		defer s.closeWG.Done()
		s.maintenance()
	}()
}

func (s *serverSession) confirmLocked() {
	if !s.confirmed {
		s.confirmed = true
		// The packet may have come from another path than the handshake.
		go s.server.dropHalfOpen(s, s.pathAddrs[0])
	}
}

func (s *serverSession) announceWindowsLocked() {
	_ = s.sendFrameLocked(streamFrame{
		kind:  frameWindows,
		id:    s.server.cfg.StreamWindow,
		value: s.server.cfg.ConnWindow,
	})
}

func (s *serverSession) handlePacket(pkt []byte, addr net.Addr, now time.Time) {
	if len(pkt) < 12+1+16 {
		return
	}
	// Lock-free fast path for established sessions (avoids 2 extra mutex locks per packet).
	if keys := s.keysPtr.Load(); keys != nil {
		path, c, frame, err := keys.open(pkt)
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.err == nil {
			s.handleDataFrameLocked(path, c, frame, addr, now)
		}
		s.mu.Unlock()
		return
	}
	counter := binary.BigEndian.Uint64(pkt[4:12])
	isPQ := counter&phaseBit != 0

	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return
	}
	if s.kem != nil && !isPQ {
		initial := s.initialKeys
		s.mu.Unlock()
		path, _, frame, err := initial.open(pkt)
		if err != nil {
			return
		}
		s.handleKEMFrame(initial, path, frame, addr, now)
		return
	}
	if s.kem != nil && isPQ && s.kem.pqKeys != nil {
		pqKeys := s.kem.pqKeys
		s.mu.Unlock()
		path, c, frame, err := pqKeys.open(pkt)
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.err != nil {
			s.mu.Unlock()
			return
		}
		if s.keys == nil {
			s.keys = pqKeys
			s.keysPtr.Store(pqKeys)
			s.kem = nil
			s.initialKeys = nil
			s.pathAddrs[path] = addr
			s.lastRecv = now
			s.confirmLocked()
			s.mu.Unlock()
			s.start()
			s.mu.Lock()
			if s.err == nil && frame[0]&0x3f == 0x0f {
				s.handleDataFrameLocked(path, c, frame, addr, now)
			}
			s.mu.Unlock()
			return
		}
		s.handleDataFrameLocked(path, c, frame, addr, now)
		s.mu.Unlock()
		return
	}
	keys := s.keys
	s.mu.Unlock()
	if keys == nil {
		return
	}
	path, c, frame, err := keys.open(pkt)
	if err != nil {
		return
	}
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return
	}
	s.handleDataFrameLocked(path, c, frame, addr, now)
	s.mu.Unlock()
}

func (s *serverSession) handleKEMFrame(initial *sessionKeys, path byte, frame []byte, addr net.Addr, now time.Time) {
	if len(frame) < 9 || frame[0]&0x3f != kemFrameType {
		return
	}
	kind, n, index := frame[1], frame[2], frame[3]
	seed := binary.BigEndian.Uint32(frame[4:8])
	dlen := int(frame[8])
	if len(frame) < 9+dlen {
		return
	}
	data := frame[9 : 9+dlen]

	s.mu.Lock()
	kem := s.kem
	if s.err != nil || kem == nil {
		s.mu.Unlock()
		return
	}
	s.lastRecv = now
	s.pathAddrs[path] = addr

	if kind == 5 {
		if kem.done {
			parts := kem.cipherPart
			s.mu.Unlock()
			s.sendKEMCiphertext(initial, path, addr, parts)
			return
		}
		s.mu.Unlock()
		return
	}
	if kem.done || n != keyPieces {
		s.mu.Unlock()
		return
	}
	switch {
	case kind == 1 && index < keyPieces && len(data) == kemPiece && kem.parts[index] == nil:
		kem.parts[index] = append([]byte(nil), data...)
	case kind == 2 && len(data) == kemPiece+2 && kem.repairs[seed] == nil && len(kem.repairs) < 2*keyPieces:
		kem.repairs[seed] = append([]byte(nil), data...)
	default:
		s.mu.Unlock()
		return
	}
	kem.have++
	if kem.have < keyPieces {
		s.mu.Unlock()
		return
	}
	if !handshakeFEC.recoverSources(kem.parts, kem.repairs) {
		kem.have = keyPieces - 1
		s.mu.Unlock()
		return
	}
	pub := make([]byte, mlkem.EncapsulationKeySize768)
	for i, p := range kem.parts {
		if len(p) != kemPiece {
			s.mu.Unlock()
			return
		}
		copy(pub[i*kemPiece:], p)
	}
	ek, err := mlkem.NewEncapsulationKey768(pub)
	if err != nil {
		s.mu.Unlock()
		return
	}
	secret, ciphertext := ek.Encapsulate()
	prk := hkdf.Extract(sha256.New, secret, kem.chain)
	digestInput := make([]byte, 0, len(pub)+len(ciphertext))
	digestInput = append(digestInput, pub...)
	digestInput = append(digestInput, ciphertext...)
	digest := sha256.Sum256(digestInput)
	pq := &sessionKeys{
		id:        s.id,
		caps:      s.caps,
		datagrams: s.caps&capDatagrams != 0,
		phase:     phaseBit,
	}
	pq.recv, err = packetAEAD(prk, "tsubasa key c2s pq v1|", digest[:])
	if err != nil {
		s.mu.Unlock()
		return
	}
	pq.send, err = packetAEAD(prk, "tsubasa key s2c pq v1|", digest[:])
	if err != nil {
		s.mu.Unlock()
		return
	}
	padded := make([]byte, cipherPieces*kemPiece)
	copy(padded, ciphertext)
	cparts := make([][]byte, cipherPieces)
	for i := range cparts {
		cparts[i] = padded[i*kemPiece : (i+1)*kemPiece]
	}
	kem.done = true
	kem.cipherPart = cparts
	kem.pqKeys = pq
	s.mu.Unlock()

	s.sendKEMCiphertext(initial, path, addr, cparts)
}

func (s *serverSession) sendKEMCiphertext(initial *sessionKeys, path byte, addr net.Addr, parts [][]byte) {
	for i, part := range parts {
		pkt, err := buildKEMPacket(initial, path, 3, cipherPieces, byte(i), 0, part)
		if err == nil {
			if wrapped, werr := s.server.mask.wrap(pkt); werr == nil {
				_, _ = s.server.conn.WriteTo(wrapped, addr)
			}
		}
	}
	extra, err := rand.Int(rand.Reader, big.NewInt(5))
	if err != nil {
		return
	}
	for range cipherPieces + int(extra.Int64()) {
		var raw [4]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return
		}
		seed := binary.BigEndian.Uint32(raw[:])
		pkt, err := buildKEMPacket(initial, path, 4, cipherPieces, 0, seed, handshakeFEC.encodeRepair(parts, seed))
		if err == nil {
			if wrapped, werr := s.server.mask.wrap(pkt); werr == nil {
				_, _ = s.server.conn.WriteTo(wrapped, addr)
			}
		}
	}
}

func buildKEMPacket(keys *sessionKeys, path, kind, n, index byte, seed uint32, data []byte) ([]byte, error) {
	size, err := handshakeSize()
	if err != nil {
		return nil, err
	}
	frame := make([]byte, size-28)
	frame[0], frame[1], frame[2], frame[3] = kemFrameType, kind, n, index
	binary.BigEndian.PutUint32(frame[4:], seed)
	frame[8] = byte(len(data))
	copy(frame[9:], data)
	return keys.seal(path, frame)
}

func (s *serverSession) handleDataFrameLocked(path byte, counter uint64, frame []byte, addr net.Addr, now time.Time) {
	s.lastRecv = now
	s.confirmLocked()
	if counter >= s.pathHighest[path] {
		s.pathHighest[path] = counter
		s.pathAddrs[path] = addr
	}
	kind := frame[0] & 0x3f
	if frame[0]&0x80 != 0 {
		end := len(frame) - 2
		if end < 1 {
			return
		}
		start := end - int(binary.BigEndian.Uint16(frame[end:]))
		if start < 1 {
			return
		}
		frame = frame[:start]
	}
	if kind != 0x0f || len(frame) < 7 {
		return
	}
	n := int(binary.BigEndian.Uint16(frame[1:]))
	if n > len(frame)-7 {
		return
	}
	tok := binary.BigEndian.Uint32(frame[3:])
	if !s.hasToken {
		s.token = tok
		s.hasToken = true
		s.announceWindowsLocked()
	} else if tok != s.token {
		return
	}
	// Fast path: parse in place first so pure ACK/tally/gone packets (pn == 0)
	// never allocate or copy. Only copy when pn > 0 (which may be retained by
	// receiver.held or FEC stripes across reads).
	pn, _, frames, _, err := parseStreamPacket(frame[7 : 7+n])
	if err != nil {
		return
	}
	for len(frames) > 0 {
		switch frames[0].kind {
		case frameGone:
			go s.shutdown(net.ErrClosed)
			return
		case frameTally:
			t := frames[0].tally
			if s.sender.ack(t, now) {
				s.notify()
			}
			// Fast repair-gap unblock: if the peer is already receiving packets well
			// past pending[0] while cumulative ACK sits on a non-pending packet (e.g.
			// a dropped frameRepair), advance the receiver's floor immediately rather
			// than waiting for the 5ms tick and end-of-stripe.
			if t != nil && len(s.sender.pending) > 0 {
				headPN := s.sender.pending[0].pn
				if s.sender.acked < headPN && t.largest > headPN+uint64(s.sender.stripeLen()) && s.sender.probeAck != s.sender.acked &&
					(s.sender.first == 0 || s.sender.next-s.sender.first < receiveStripeSpan-16) {
					_ = s.sender.probe(now, s.emitLocked, headPN)
				}
			}
			frames = frames[1:]
			continue
		}
		break
	}
	if pn == 0 {
		return
	}
	pn, back, frames, own, err := parseStreamPacket(append([]byte(nil), frame[7:7+n]...))
	if err != nil {
		return
	}
	for len(frames) > 0 && (frames[0].kind == frameTally || frames[0].kind == frameGone) {
		frames = frames[1:]
	}
	s.settleAgain = 0
	s.receiver.accept(path, pn, back, frames, own, now, s.deliverLocked)
	if s.pendingAck == 0 {
		s.ackSince = now
	}
	s.pendingAck++
	if s.pendingAck >= s.ackThreshold() {
		s.sendAckLocked()
	}
}

func (s *serverSession) notify() {
	if s.waiters > 0 {
		close(s.wake)
		s.wake = make(chan struct{})
	}
}

func (s *serverSession) roundTrip() time.Duration {
	if s.sender.rtt > 0 {
		return s.sender.rtt
	}
	return initialRTT
}

func (s *serverSession) reportGap() time.Duration {
	gap := s.roundTrip() / 16
	if gap < 2*time.Millisecond {
		return 2 * time.Millisecond
	}
	if gap > 20*time.Millisecond {
		return 20 * time.Millisecond
	}
	return gap
}

func (s *serverSession) ackThreshold() int {
	if s.ackEvery <= 0 {
		return defaultAckEvery
	}
	return s.ackEvery
}

func (s *serverSession) sendAckLocked() {
	if !s.hasToken {
		return
	}
	var raw [256]byte
	report := appendStreamFrame(raw[16:16], streamFrame{kind: frameTally, tally: s.receiver.report(time.Now(), s.roundTrip())})
	n := len(report)
	var hdrBuf [10]byte
	hdr := binary.AppendUvarint(hdrBuf[:0], uint64(n))
	// Build directly in a pooledFrame (headroom + 1-byte pn=0 + varint len + report).
	pf := getPooledFrame()
	need := serverFrameHeadroom + 1 + len(hdr) + n
	if cap(pf.buf) < need {
		pf.buf = make([]byte, need)
	} else {
		pf.buf = pf.buf[:need]
	}
	pf.buf[serverFrameHeadroom] = 0
	copy(pf.buf[serverFrameHeadroom+1:], hdr)
	copy(pf.buf[serverFrameHeadroom+1+len(hdr):], report)
	pf.buf[0] = 0x0f
	binary.BigEndian.PutUint16(pf.buf[1:], uint16(1+len(hdr)+n))
	binary.BigEndian.PutUint32(pf.buf[3:], s.token)
	pf.framed = true
	s.enqueueOutLocked(pf.buf[serverFrameHeadroom:], pf, false)
	s.pendingAck = 0
	s.ackSince = time.Time{}
}

func (s *serverSession) sendFrameLocked(f streamFrame) error {
	if s.err != nil {
		return s.err
	}
	return s.sender.queue(f, s.server.cfg.FEC, s.server.budget, time.Now(), s.emitLocked)
}

func (s *serverSession) emitTokenLocked(own []byte, tok any) error {
	if s.err != nil {
		return s.err
	}
	if len(own) == 0 || len(own) > s.server.budget {
		return errors.New("tsubasa: stream packet too large")
	}
	pf := tok.(*pooledFrame)
	if len(pf.buf) >= serverFrameHeadroom+len(own) && &pf.buf[serverFrameHeadroom] == &own[0] {
		if !pf.framed {
			pf.buf[0] = 0x0f
			binary.BigEndian.PutUint16(pf.buf[1:], uint16(len(own)))
			binary.BigEndian.PutUint32(pf.buf[3:], s.token)
			pf.buf = pf.buf[:serverFrameHeadroom+len(own)]
			pf.framed = true
		}
		pf.retain()
		return s.enqueueOutLocked(own, pf, true)
	}
	return s.emitLocked(own)
}

func (s *serverSession) emitLocked(own []byte) error {
	if s.err != nil {
		return s.err
	}
	if len(own) == 0 || len(own) > s.server.budget {
		return errors.New("tsubasa: stream packet too large")
	}
	pf := getPooledFrame()
	need := serverFrameHeadroom + len(own)
	if cap(pf.buf) < need {
		pf.buf = make([]byte, need)
	} else {
		pf.buf = pf.buf[:need]
	}
	pf.buf[0] = 0x0f
	binary.BigEndian.PutUint16(pf.buf[1:], uint16(len(own)))
	binary.BigEndian.PutUint32(pf.buf[3:], s.token)
	copy(pf.buf[serverFrameHeadroom:], own)
	pf.framed = true
	return s.enqueueOutLocked(own, pf, true)
}

func (s *serverSession) enqueueOutLocked(own []byte, pf *pooledFrame, checkPace bool) error {
	if checkPace && own[0] != 0 {
		s.sender.paceAccount(time.Now())
	}
	path := s.sender.path(1)
	addr := s.pathAddrs[path]
	if addr == nil {
		addr = s.pathAddrs[0]
	}
	s.outLen.Add(1)
	select {
	case s.out <- serverOutgoing{path: path, frame: pf.buf, pf: pf, addr: addr}:
	default:
		s.outLen.Add(-1)
		pf.release()
		// Put control/data back-pressure on writeLoop drain rather than losing state.
		if own[0] != 0 {
			return errSendWindow
		}
	}
	return s.err
}

func (s *serverSession) writeLoop() {
	if s.server.batch != nil {
		s.writeLoopBatch()
		return
	}
	rc := randChunk{pos: 4096}
	for {
		select {
		case <-s.done:
			return
		case p := <-s.out:
			if int(s.outLen.Add(-1)) <= cap(s.out)*3/4-1 && s.waiterCount.Load() > 0 {
				s.mu.Lock()
				s.notify()
				s.mu.Unlock()
			}
			keys := s.keysPtr.Load()
			if keys == nil {
				if p.pf != nil {
					p.pf.release()
				}
				continue
			}
			pb := serverPacketPool.Get().(*[]byte)
			var hdr []byte
			if s.server.mask.block != nil {
				hdr = rc.next17()
			}
			packet, err := sealAndWrapInto(*pb, keys, s.server.mask, p.path, p.frame, hdr)
			if p.pf != nil {
				p.pf.release()
			}
			if err == nil {
				_, _ = s.server.conn.WriteTo(packet, p.addr)
			}
			if cap(*pb) == serverPacketBufCap {
				serverPacketPool.Put(pb)
			}
		}
	}
}

func (s *serverSession) writeLoopBatch() {
	var pending [serverBatchSize]serverOutgoing
	var pktBufs [serverBatchSize]*[]byte
	msgs := s.server.batch.newWriteMsgs()
	rc := randChunk{pos: 4096}
	for {
		var first serverOutgoing
		select {
		case <-s.done:
			return
		case first = <-s.out:
		}
		count := 1
		pending[0] = first
	drain:
		for count < serverBatchSize {
			select {
			case next := <-s.out:
				pending[count] = next
				count++
			default:
				break drain
			}
		}
		if int(s.outLen.Add(-int32(count))) <= cap(s.out)*3/4 && s.waiterCount.Load() > 0 {
			s.mu.Lock()
			if s.waiters > 0 {
				s.notify()
			}
			s.mu.Unlock()
		}
		keys := s.keysPtr.Load()
		nMsgs := 0
		for i := range count {
			p := pending[i]
			if keys != nil {
				pb := serverPacketPool.Get().(*[]byte)
				var hdr []byte
				if s.server.mask.block != nil {
					hdr = rc.next17()
				}
				packet, err := sealAndWrapInto(*pb, keys, s.server.mask, p.path, p.frame, hdr)
				if err == nil {
					msgs[nMsgs].Buffers[0] = packet
					msgs[nMsgs].Addr = p.addr
					pktBufs[nMsgs] = pb
					nMsgs++
				} else if cap(*pb) == serverPacketBufCap {
					serverPacketPool.Put(pb)
				}
			}
			if p.pf != nil {
				p.pf.release()
			}
			pending[i] = serverOutgoing{}
		}
		if nMsgs > 0 {
			_, _ = s.server.batch.writeBatch(msgs[:nMsgs])
			for i := range nMsgs {
				msgs[i].Buffers[0] = nil
				msgs[i].Addr = nil
				if pb := pktBufs[i]; pb != nil && cap(*pb) == serverPacketBufCap {
					serverPacketPool.Put(pb)
				}
				pktBufs[i] = nil
			}
		}
	}
}

func (s *serverSession) maintenance() {
	t := time.NewTicker(ackTick)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case now := <-t.C:
			s.mu.Lock()
			if s.err == nil && s.hasToken {
				if s.pendingAck > 0 && now.Sub(s.ackSince) >= s.ackDelay {
					s.sendAckLocked()
				} else if s.settleAgain > 0 && !now.Before(s.settleAt) {
					s.sendAckLocked()
					s.settleAgain--
					s.settleAt = now.Add(s.reportGap())
				} else if s.receiver.settleTick(now, s.roundTrip()) {
					s.sendAckLocked()
					s.settleAgain, s.settleAt = settleRepeats, now.Add(s.reportGap())
				}
				for id, f := range s.finishing {
					s.finishLocked(id, f)
				}
				ok, err := s.sender.tick(now, s.emitLocked)
				if err != nil || !ok {
					go s.shutdown(os.ErrDeadlineExceeded)
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *serverSession) shutdown(err error) {
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return
	}
	s.err = err
	close(s.done)
	for _, st := range s.flows {
		st.dropLocked(err)
	}
	for _, pc := range s.udpFlows {
		pc.dropLocked(err)
	}
	if s.paceTimer != nil {
		s.paceTimer.Stop()
	}
	s.notify()
	s.mu.Unlock()
	if s.server.sessions.CompareAndDelete(s.id, s) {
		s.server.numSess.Add(-1)
	}
	s.closeWG.Wait()
	// Drain any remaining queued outgoing frames and release sender buffers.
	for {
		select {
		case p := <-s.out:
			if p.pf != nil {
				p.pf.release()
			}
		default:
			s.mu.Lock()
			s.sender.releaseAll()
			s.mu.Unlock()
			return
		}
	}
}

func (s *serverSession) creditLocked(n uint64) {
	s.consumed += n
	if s.consumed-s.lastCredit >= creditStep {
		s.lastCredit = s.consumed
		_ = s.sendFrameLocked(streamFrame{kind: frameLimit, value: s.consumed + s.server.cfg.ConnWindow})
	}
}

func (s *serverSession) deliverLocked(f streamFrame) {
	switch f.kind {
	case frameAckFrequency:
		if f.id <= s.ackSeq {
			return
		}
		s.ackSeq = f.id
		s.ackEvery = min(max(int(f.value), 1), maxAckEvery)
		if f.offset >= uint64(maxAckDelay/time.Microsecond) {
			s.ackDelay = maxAckDelay
		} else {
			s.ackDelay = time.Duration(f.offset) * time.Microsecond
		}
	case frameWindows:
		s.connMax = f.value
		s.connLimitSet = true
		s.notify()
	case frameLimit:
		if f.id == 0 {
			if !s.connLimitSet || f.value > s.connMax {
				s.connMax = f.value
				s.connLimitSet = true
				s.notify()
			}
			return
		}
		if st := s.flows[f.id]; st != nil && (!st.limitSet || f.value > st.limit) {
			st.limit = f.value
			st.limitSet = true
			s.notify()
		}
	case frameOpen:
		target := string(f.data)
		if len(target) == 0 || len(target) > 255 {
			return
		}
		if len(s.flows)+len(s.udpFlows) >= maxStreams {
			_ = s.sendFrameLocked(streamFrame{kind: frameReset, id: f.id, value: 1})
			return
		}
		if strings.HasPrefix(target, "udp:") {
			if s.server.cfg.OnPacket == nil || s.udpFlows[f.id] != nil {
				return
			}
			dst := strings.TrimPrefix(target, "udp:")
			pc := &serverPacketConn{
				s:             s,
				id:            f.id,
				dst:           dst,
				dstAddr:       M.ParseSocksaddr(dst),
				done:          make(chan struct{}),
				input:         make(chan []byte, 64),
				readDeadline:  pipe.MakeDeadline(),
				writeDeadline: pipe.MakeDeadline(),
			}
			s.udpFlows[f.id] = pc
			src := s.pathAddrs[0]
			go s.server.cfg.OnPacket(s.server.ctx, pc, dst, src)
			return
		}
		if s.server.cfg.OnStream == nil || s.flows[f.id] != nil {
			return
		}
		st := &serverStream{
			s:             s,
			id:            f.id,
			limit:         s.server.cfg.StreamWindow,
			readDeadline:  pipe.MakeDeadline(),
			writeDeadline: pipe.MakeDeadline(),
		}
		s.flows[f.id] = st
		src := s.pathAddrs[0]
		go s.server.cfg.OnStream(s.server.ctx, st, target, src)
	case frameData:
		if pc := s.udpFlows[f.id]; pc != nil {
			if f.fin {
				pc.dropLocked(net.ErrClosed)
			}
			return
		}
		st := s.flows[f.id]
		if st == nil {
			s.lateDataLocked(f)
			return
		}
		st.receiveLocked(f)
	case frameDatagram:
		pc := s.udpFlows[f.id]
		if pc == nil {
			return
		}
		data := append([]byte(nil), f.data...)
		select {
		case pc.input <- data:
		default:
		}
	case frameReset:
		if st := s.flows[f.id]; st != nil {
			if st.fin {
				// The upload is complete, but may not have been read yet.
				st.writeErr = net.ErrClosed
				s.notify()
			} else {
				st.dropLocked(net.ErrClosed)
			}
		}
		if pc := s.udpFlows[f.id]; pc != nil {
			pc.dropLocked(net.ErrClosed)
		}
	case framePing:
		_ = s.sendFrameLocked(streamFrame{kind: framePing})
	}
}

func (s *serverSession) lateDataLocked(f streamFrame) {
	prev, ok := s.retired[f.id]
	end := f.offset + uint64(len(f.data))
	if !ok || end < prev.highest || end > prev.limit {
		return
	}
	s.creditLocked(end - prev.highest)
	if f.fin {
		delete(s.retired, f.id)
	} else {
		if prev.finish != nil && !prev.finish.stop {
			prev.finish.stop = true
			s.finishLocked(f.id, prev.finish)
		}
		prev.highest = end
		s.retired[f.id] = prev
	}
}

func (s *serverSession) waitOutLocked(timeout <-chan struct{}) error {
	s.waiterCount.Add(1)
	if int(s.outLen.Load()) < cap(s.out)*3/4 {
		s.waiterCount.Add(-1)
		return nil
	}
	wake := s.wake
	done := s.done
	s.waiters++
	s.mu.Unlock()
	var err error
	select {
	case <-wake:
	case <-done:
		err = net.ErrClosed
	case <-timeout:
		err = os.ErrDeadlineExceeded
	}
	s.mu.Lock()
	s.waiters--
	s.waiterCount.Add(-1)
	if s.err != nil {
		return s.err
	}
	return err
}

func (s *serverSession) waitLocked(timeout <-chan struct{}) error {
	wake := s.wake
	done := s.done
	s.waiters++
	s.waiterCount.Add(1)
	s.mu.Unlock()
	var err error
	select {
	case <-wake:
	case <-done:
		err = net.ErrClosed
	case <-timeout:
		err = os.ErrDeadlineExceeded
	}
	s.mu.Lock()
	s.waiters--
	s.waiterCount.Add(-1)
	if s.err != nil {
		return s.err
	}
	return err
}

func (s *serverSession) waitPaceLocked(d time.Duration, timeout <-chan struct{}) error {
	var timer *time.Timer
	reused := false
	if !s.paceBusy {
		if s.paceTimer == nil {
			s.paceTimer = time.NewTimer(d)
		} else {
			if !s.paceTimer.Stop() {
				select {
				case <-s.paceTimer.C:
				default:
				}
			}
			s.paceTimer.Reset(d)
		}
		timer = s.paceTimer
		s.paceBusy = true
		reused = true
	} else {
		timer = time.NewTimer(d)
	}
	wake := s.wake
	done := s.done
	s.waiters++
	s.waiterCount.Add(1)
	s.mu.Unlock()
	var err error
	select {
	case <-wake:
	case <-timer.C:
	case <-done:
		err = net.ErrClosed
	case <-timeout:
		err = os.ErrDeadlineExceeded
	}
	s.mu.Lock()
	s.waiters--
	s.waiterCount.Add(-1)
	if reused {
		s.paceBusy = false
	} else {
		timer.Stop()
	}
	if s.err != nil {
		return s.err
	}
	return err
}

type serverStream struct {
	s  *serverSession
	id uint64

	err                         error
	readDeadline, writeDeadline pipe.Deadline
	sent, limit                 uint64
	limitSet                    bool
	finish                      *streamFinish // set once the write side is closed
	writeErr                    error         // set once the client stopped reading

	read, next, highest, lastCredit uint64
	fin                             bool
	input                           bytes.Buffer
	pending                         []segment
}

func (st *serverStream) receiveLocked(f streamFrame) {
	end := f.offset + uint64(len(f.data))
	if end > st.highest {
		if end-st.read > st.s.server.cfg.StreamWindow {
			st.dropLocked(errors.New("tsubasa: stream window exceeded"))
			return
		}
		st.highest = end
	}
	if f.fin {
		st.fin = true
		st.s.notify()
	}
	if end <= st.next {
		return
	}
	if f.offset <= st.next {
		st.input.Write(f.data[st.next-f.offset:])
		st.next = end
		st.drainPendingLocked()
		st.s.notify()
		return
	}
	if len(st.pending) >= 512 {
		return
	}
	st.pending = append(st.pending, segment{offset: f.offset, data: append([]byte(nil), f.data...)})
	sort.Slice(st.pending, func(i, j int) bool { return st.pending[i].offset < st.pending[j].offset })
}

func (st *serverStream) drainPendingLocked() {
	for len(st.pending) > 0 && st.pending[0].offset <= st.next {
		seg := st.pending[0]
		end := seg.offset + uint64(len(seg.data))
		if end > st.next {
			st.input.Write(seg.data[st.next-seg.offset:])
			st.next = end
		}
		st.pending = st.pending[1:]
	}
}

func (st *serverStream) Read(b []byte) (int, error) {
	s := st.s
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if st.input.Len() > 0 {
			n, _ := st.input.Read(b)
			st.read += uint64(n)
			if st.read-st.lastCredit >= creditStep {
				st.lastCredit = st.read
				_ = s.sendFrameLocked(streamFrame{kind: frameLimit, id: st.id, value: st.read + s.server.cfg.StreamWindow})
			}
			s.creditLocked(uint64(n))
			return n, nil
		}
		if st.fin && st.next >= st.highest {
			return 0, io.EOF
		}
		if st.err != nil {
			return 0, st.err
		}
		if s.err != nil {
			return 0, s.err
		}
		timeout := st.readDeadline.Wait()
		if err := s.waitLocked(timeout); err != nil {
			return 0, err
		}
	}
}

func (st *serverStream) Write(b []byte) (int, error) {
	s := st.s
	s.mu.Lock()
	defer s.mu.Unlock()
	written := 0
	for len(b) > 0 {
		if st.err != nil {
			return written, st.err
		}
		if st.writeErr != nil {
			return written, st.writeErr
		}
		if st.finish != nil {
			return written, net.ErrClosed
		}
		if s.err != nil {
			return written, s.err
		}
		timeout := st.writeDeadline.Wait()
		select {
		case <-timeout:
			return written, os.ErrDeadlineExceeded
		default:
		}
		if len(s.out) >= cap(s.out)*3/4 {
			if err := s.waitOutLocked(timeout); err != nil {
				return written, err
			}
			continue
		}
		if st.sent >= st.limit || s.sent >= s.connMax || s.sender.full() {
			if err := s.waitLocked(timeout); err != nil {
				return written, err
			}
			continue
		}
		// Coalesce sub-200us pacing sleeps into tiny ~8-15 packet micro-bursts
		// so Go timer/futex wakeup latency (~35us) cannot cap throughput at ~40MB/s
		// while preserving exact long-run paced average rate via paceNext.
		if wait := s.sender.paceWait(time.Now()); wait >= 200*time.Microsecond {
			if err := s.waitPaceLocked(wait, timeout); err != nil {
				return written, err
			}
			continue
		}
		reserve := 64
		if st.id < 1<<21 && st.sent < 1<<28 && s.sender.next < 1<<28 {
			// worst-case own overhead: pn(4) + back(3) + frameMember(5) + frameData(11) = 23B
			reserve = 24
		}
		n := min(len(b), s.server.budget-reserve)
		if left := st.limit - st.sent; uint64(n) > left {
			n = int(left)
		}
		if left := s.connMax - s.sent; uint64(n) > left {
			n = int(left)
		}
		if err := s.sendFrameLocked(streamFrame{kind: frameData, id: st.id, offset: st.sent, data: b[:n]}); err != nil {
			if errors.Is(err, errSendWindow) {
				if len(s.out) >= cap(s.out)*3/4 {
					if werr := s.waitOutLocked(timeout); werr != nil {
						return written, werr
					}
					continue
				}
				if werr := s.waitLocked(timeout); werr != nil {
					return written, werr
				}
				continue
			}
			return written, err
		}
		st.sent += uint64(n)
		s.sent += uint64(n)
		written += n
		b = b[n:]
	}
	return written, nil
}

// streamFinish tracks the end of a download. Maintenance retries whatever could
// not be sent at once.
type streamFinish struct {
	offset uint64
	pn     uint64 // the packet with the FIN, once sent
	stop   bool   // reset the upload, as nobody reads it anymore
}

func (s *serverSession) finishLocked(id uint64, f *streamFinish) {
	if f.pn == 0 {
		pn := s.sender.next
		if s.sendFrameLocked(streamFrame{kind: frameData, id: id, offset: f.offset, fin: true}) == nil {
			f.pn = pn
		}
	}
	// A reset overtaking the download would discard the rest of it.
	done := f.pn != 0 && (!f.stop || s.sender.acked > f.pn &&
		s.sendFrameLocked(streamFrame{kind: frameReset, id: id, value: 1}) == nil)
	if done {
		delete(s.finishing, id)
		return
	}
	if s.finishing == nil {
		s.finishing = make(map[uint64]*streamFinish)
	}
	s.finishing[id] = f
}

// CloseWrite ends the download and keeps receiving the upload.
func (st *serverStream) CloseWrite() error {
	st.s.mu.Lock()
	defer st.s.mu.Unlock()
	if st.err != nil {
		return st.err
	}
	st.closeWriteLocked()
	return nil
}

func (st *serverStream) closeWriteLocked() {
	if st.finish != nil {
		return
	}
	st.finish = &streamFinish{offset: st.sent}
	st.s.finishLocked(st.id, st.finish)
	st.s.notify()
}

func (st *serverStream) Close() error {
	s := st.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if st.err != nil {
		return nil
	}
	st.closeWriteLocked()
	if !st.fin && st.highest > st.read {
		// The client may be waiting for a window that will not open again.
		st.finish.stop = true
		s.finishLocked(st.id, st.finish)
	}
	st.dropLocked(net.ErrClosed)
	return nil
}

func (st *serverStream) dropLocked(err error) {
	if st.err != nil {
		return
	}
	st.err = err
	delete(st.s.flows, st.id)
	if !st.fin {
		if st.s.retired == nil {
			st.s.retired = make(map[uint64]retiredStream)
		}
		if len(st.s.retired) >= 2*maxStreams {
			var oldestID uint64
			var oldest retiredStream
			first := true
			for id, rs := range st.s.retired {
				if first || id < oldestID {
					oldestID, oldest, first = id, rs, false
				}
			}
			delete(st.s.retired, oldestID)
			if oldest.limit > oldest.highest {
				st.s.creditLocked(oldest.limit - oldest.highest)
			}
		}
		st.s.retired[st.id] = retiredStream{highest: st.highest, limit: st.lastCredit + st.s.server.cfg.StreamWindow, finish: st.finish}
	}
	st.s.creditLocked(st.highest - st.read)
	st.input = bytes.Buffer{}
	st.pending = nil
	st.SetDeadline(time.Time{})
	st.s.notify()
}

func (st *serverStream) LocalAddr() net.Addr { return st.s.server.conn.LocalAddr() }

func (st *serverStream) RemoteAddr() net.Addr {
	st.s.mu.Lock()
	defer st.s.mu.Unlock()
	return st.s.pathAddrs[0]
}

func (st *serverStream) SetDeadline(t time.Time) error {
	st.readDeadline.Set(t)
	st.writeDeadline.Set(t)
	return nil
}
func (st *serverStream) SetReadDeadline(t time.Time) error  { st.readDeadline.Set(t); return nil }
func (st *serverStream) SetWriteDeadline(t time.Time) error { st.writeDeadline.Set(t); return nil }

type serverPacketConn struct {
	s       *serverSession
	id      uint64
	dst     string
	dstAddr net.Addr
	done    chan struct{}
	input   chan []byte

	readDeadline  pipe.Deadline
	writeDeadline pipe.Deadline
	closed        bool
}

// ReadFrom reports the flow target (not the client address) as the packet
// address, matching the inbound packet connection contract: the router writes
// each datagram to the address returned here. Reporting the tunnel source
// address made the direct outbound send client datagrams back at the client
// instead of the requested destination.
func (pc *serverPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	s := pc.s
	s.mu.Lock()
	timeout := pc.readDeadline.Wait()
	s.mu.Unlock()
	// A client may send its last datagrams right before closing the flow.
	select {
	case data := <-pc.input:
		return copy(p, data), pc.dstAddr, nil
	default:
	}
	select {
	case <-pc.done:
		select {
		case data := <-pc.input:
			return copy(p, data), pc.dstAddr, nil
		default:
		}
		return 0, nil, net.ErrClosed
	case <-s.done:
		return 0, nil, net.ErrClosed
	case <-timeout:
		return 0, nil, os.ErrDeadlineExceeded
	case data := <-pc.input:
		return copy(p, data), pc.dstAddr, nil
	}
}

// WriteTo waits while the send window is exhausted. Any error makes the router
// close the flow, so a datagram that does not fit is dropped instead, like on
// every other path with a smaller MTU.
func (pc *serverPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	s := pc.s
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if pc.closed || s.err != nil {
			return 0, net.ErrClosed
		}
		timeout := pc.writeDeadline.Wait()
		select {
		case <-timeout:
			return 0, os.ErrDeadlineExceeded
		default:
		}
		if len(p) > s.server.budget-64 {
			return len(p), nil
		}
		if len(s.out) >= cap(s.out)*3/4 {
			if err := s.waitOutLocked(timeout); err != nil {
				return 0, err
			}
			continue
		}
		err := s.sendFrameLocked(streamFrame{kind: frameDatagram, id: pc.id, data: p})
		if err == nil {
			return len(p), nil
		}
		if !errors.Is(err, errSendWindow) {
			return 0, err
		}
		if err = s.waitLocked(timeout); err != nil {
			return 0, err
		}
	}
}

func (pc *serverPacketConn) Close() error {
	s := pc.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if !pc.closed {
		// Otherwise the client would keep sending into a flow that is gone.
		_ = s.sendFrameLocked(streamFrame{kind: frameReset, id: pc.id, value: 1})
	}
	pc.dropLocked(net.ErrClosed)
	return nil
}

func (pc *serverPacketConn) dropLocked(_ error) {
	if pc.closed {
		return
	}
	pc.closed = true
	close(pc.done)
	delete(pc.s.udpFlows, pc.id)
	pc.readDeadline.Set(time.Time{})
	pc.writeDeadline.Set(time.Time{})
	pc.s.notify()
}

func (pc *serverPacketConn) LocalAddr() net.Addr { return pc.s.server.conn.LocalAddr() }
func (pc *serverPacketConn) SetDeadline(t time.Time) error {
	pc.readDeadline.Set(t)
	pc.writeDeadline.Set(t)
	return nil
}

func (pc *serverPacketConn) SetReadDeadline(t time.Time) error { pc.readDeadline.Set(t); return nil }

func (pc *serverPacketConn) SetWriteDeadline(t time.Time) error { pc.writeDeadline.Set(t); return nil }
