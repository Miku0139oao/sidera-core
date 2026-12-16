//go:build linux

//nolint:unused
package process

import (
	"encoding/binary"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/contrab/freelru"
	"github.com/sagernet/sing/contrab/maphash"
)

const (
	sizeOfSocketDiagRequestData = 56
	sizeOfSocketDiagRequest     = syscall.SizeofNlMsghdr + sizeOfSocketDiagRequestData
	socketDiagResponseMinSize   = 72
	socketDiagByFamily          = 20
	pathProc                    = "/proc"
	socketDiagTimeout           = 100 * time.Millisecond

	processPathsAllUsers = ^uint32(0)
)

type socketDiagConn struct {
	access   sync.Mutex
	family   uint8
	protocol uint8
	fd       int
}

type socketDiagEntry struct {
	source      netip.AddrPort
	destination netip.AddrPort
	uid         uint32
	inode       uint32
}

type uidProcessPathCache struct {
	cache *freelru.Cache[uint32, *uidProcessPaths]
}

type uidProcessPaths struct {
	entries map[uint32][]string
}

func newSocketDiagConn(family, protocol uint8) *socketDiagConn {
	return &socketDiagConn{
		family:   family,
		protocol: protocol,
		fd:       -1,
	}
}

func socketDiagConnIndex(family, protocol uint8) int {
	index := 0
	if protocol == syscall.IPPROTO_UDP {
		index += 2
	}
	if family == syscall.AF_INET6 {
		index++
	}
	return index
}

func socketDiagSettings(network string, source netip.AddrPort) (family, protocol uint8, err error) {
	switch network {
	case N.NetworkTCP:
		protocol = syscall.IPPROTO_TCP
	case N.NetworkUDP:
		protocol = syscall.IPPROTO_UDP
	default:
		return 0, 0, os.ErrInvalid
	}
	switch {
	case source.Addr().Is4():
		family = syscall.AF_INET
	case source.Addr().Is6():
		family = syscall.AF_INET6
	default:
		return 0, 0, os.ErrInvalid
	}
	return family, protocol, nil
}

func newUIDProcessPathCache(ttl time.Duration) *uidProcessPathCache {
	cache := common.Must1(freelru.New[uint32, *uidProcessPaths](64, maphash.NewHasher[uint32]().Hash32, true))
	cache.SetLifetime(ttl)
	return &uidProcessPathCache{cache: cache}
}

// findProcessPaths looks the socket inode up under its creating uid first and
// then falls back to a scan of all users: the socket keeps the uid it was
// created with, while /proc reflects the current uid of the process, so a
// socket created before a privilege drop only appears under the all-user scan.
func (c *uidProcessPathCache) findProcessPaths(targetInode, uid uint32) ([]string, error) {
	for _, scanUID := range []uint32{uid, processPathsAllUsers} {
		if cached, ok := c.cache.Get(scanUID); ok {
			if processPaths, found := cached.entries[targetInode]; found {
				return processPaths, nil
			}
		}
		processPaths, err := buildProcessPathByUIDCache(scanUID)
		if err != nil {
			return nil, err
		}
		c.cache.Add(scanUID, &uidProcessPaths{entries: processPaths})
		inodePaths, found := processPaths[targetInode]
		if found {
			return inodePaths, nil
		}
	}
	return nil, E.New("process of uid(", uid, "), inode(", targetInode, ") not found")
}

func (c *socketDiagConn) Close() error {
	c.access.Lock()
	defer c.access.Unlock()
	return c.closeLocked()
}

func (c *socketDiagConn) query(source netip.AddrPort, destination netip.AddrPort) (inode, uid uint32, err error) {
	c.access.Lock()
	defer c.access.Unlock()
	request := packSocketDiagRequest(c.family, c.protocol, source, destination, false)
	for range 2 {
		err = c.ensureOpenLocked()
		if err != nil {
			return 0, 0, E.Cause(err, "dial netlink")
		}
		inode, uid, err = querySocketDiag(c.fd, request)
		if err == nil || errors.Is(err, ErrNotFound) {
			return inode, uid, err
		}
		if !shouldRetrySocketDiag(err) {
			return 0, 0, err
		}
		_ = c.closeLocked()
	}
	return 0, 0, err
}

func (c *socketDiagConn) ensureOpenLocked() error {
	if c.fd != -1 {
		return nil
	}
	fd, err := openSocketDiag()
	if err != nil {
		return err
	}
	c.fd = fd
	return nil
}

func openSocketDiag() (int, error) {
	fd, err := syscall.Socket(syscall.AF_NETLINK, syscall.SOCK_DGRAM|syscall.SOCK_CLOEXEC, syscall.NETLINK_INET_DIAG)
	if err != nil {
		return -1, err
	}
	timeout := syscall.NsecToTimeval(socketDiagTimeout.Nanoseconds())
	if err = syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_SNDTIMEO, &timeout); err != nil {
		syscall.Close(fd)
		return -1, err
	}
	if err = syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &timeout); err != nil {
		syscall.Close(fd)
		return -1, err
	}
	if err = syscall.Connect(fd, &syscall.SockaddrNetlink{
		Family: syscall.AF_NETLINK,
		Pid:    0,
		Groups: 0,
	}); err != nil {
		syscall.Close(fd)
		return -1, err
	}
	return fd, nil
}

func (c *socketDiagConn) closeLocked() error {
	if c.fd == -1 {
		return nil
	}
	err := syscall.Close(c.fd)
	c.fd = -1
	return err
}

func packSocketDiagRequest(family, protocol byte, source netip.AddrPort, destination netip.AddrPort, dump bool) []byte {
	request := make([]byte, sizeOfSocketDiagRequest)

	binary.NativeEndian.PutUint32(request[0:4], sizeOfSocketDiagRequest)
	binary.NativeEndian.PutUint16(request[4:6], socketDiagByFamily)
	flags := uint16(syscall.NLM_F_REQUEST)
	if dump {
		flags |= syscall.NLM_F_DUMP
	}
	binary.NativeEndian.PutUint16(request[6:8], flags)
	binary.NativeEndian.PutUint32(request[8:12], 0)
	binary.NativeEndian.PutUint32(request[12:16], 0)

	request[16] = family
	request[17] = protocol
	request[18] = 0
	request[19] = 0
	if dump {
		binary.NativeEndian.PutUint32(request[20:24], 0xFFFFFFFF)
	}
	requestSource := source
	requestDestination := destination
	if protocol == syscall.IPPROTO_UDP && !dump && destination.IsValid() {
		// udp_dump_one expects the exact-match endpoints reversed for historical reasons.
		requestSource, requestDestination = destination, source
	}
	binary.BigEndian.PutUint16(request[24:26], requestSource.Port())
	binary.BigEndian.PutUint16(request[26:28], requestDestination.Port())
	if family == syscall.AF_INET6 {
		copy(request[28:44], requestSource.Addr().AsSlice())
		if requestDestination.IsValid() {
			copy(request[44:60], requestDestination.Addr().AsSlice())
		}
	} else {
		copy(request[28:32], requestSource.Addr().AsSlice())
		if requestDestination.IsValid() {
			copy(request[44:48], requestDestination.Addr().AsSlice())
		}
	}
	binary.NativeEndian.PutUint32(request[60:64], 0)
	binary.NativeEndian.PutUint64(request[64:72], 0xFFFFFFFFFFFFFFFF)
	return request
}

func querySocketDiag(fd int, request []byte) (inode, uid uint32, err error) {
	_, err = syscall.Write(fd, request)
	if err != nil {
		return 0, 0, E.Cause(err, "write netlink request")
	}
	buffer := make([]byte, 64<<10)
	n, err := syscall.Read(fd, buffer)
	if err != nil {
		return 0, 0, E.Cause(err, "read netlink response")
	}
	messages, err := syscall.ParseNetlinkMessage(buffer[:n])
	if err != nil {
		return 0, 0, E.Cause(err, "parse netlink message")
	}
	for _, message := range messages {
		switch message.Header.Type {
		case syscall.NLMSG_ERROR:
			err = unpackSocketDiagError(&message)
			if err != nil {
				return 0, 0, err
			}
		case socketDiagByFamily:
			entry, valid := unpackSocketDiagEntry(&message)
			if valid && (entry.inode != 0 || entry.uid != 0) {
				return entry.inode, entry.uid, nil
			}
		}
	}
	return 0, 0, ErrNotFound
}

// The dump only filters by port (inet_diag_dump_icsk, udp_dump), so every socket
// in the namespace with the requested local port is returned regardless of address.
// A dual-stack socket carrying a v4-mapped address is only listed under AF_INET6.
func dumpSocketDiag(family, protocol uint8, source netip.AddrPort, destination netip.AddrPort) (inode, uid uint32, err error) {
	families := []uint8{family}
	if family == syscall.AF_INET {
		families = append(families, syscall.AF_INET6)
	}
	for _, dumpFamily := range families {
		inode, uid, err = dumpSocketDiagFamily(dumpFamily, protocol, source, destination)
		if err == nil || !errors.Is(err, ErrNotFound) {
			return inode, uid, err
		}
	}
	return 0, 0, ErrNotFound
}

func dumpSocketDiagFamily(family, protocol uint8, source netip.AddrPort, destination netip.AddrPort) (inode, uid uint32, err error) {
	// Parsed entries carry unmapped addresses, so compare against unmapped ports.
	source = netip.AddrPortFrom(source.Addr().Unmap(), source.Port())
	destination = netip.AddrPortFrom(destination.Addr().Unmap(), destination.Port())
	fd, err := openSocketDiag()
	if err != nil {
		return 0, 0, E.Cause(err, "dial netlink")
	}
	defer syscall.Close(fd)
	_, err = syscall.Write(fd, packSocketDiagRequest(family, protocol, source, netip.AddrPort{}, true))
	if err != nil {
		return 0, 0, E.Cause(err, "write netlink request")
	}
	var (
		localMatch       socketDiagEntry
		hasLocalMatch    bool
		wildcardMatch    socketDiagEntry
		hasWildcardMatch bool
		buffer           = make([]byte, 64<<10)
		n                int
		messages         []syscall.NetlinkMessage
	)
	for {
		n, err = syscall.Read(fd, buffer)
		if err != nil {
			return 0, 0, E.Cause(err, "read netlink response")
		}
		messages, err = syscall.ParseNetlinkMessage(buffer[:n])
		if err != nil {
			return 0, 0, E.Cause(err, "parse netlink message")
		}
		if len(messages) == 0 {
			return 0, 0, E.New("empty netlink response")
		}
		for _, message := range messages {
			switch message.Header.Type {
			case syscall.NLMSG_DONE:
				if hasLocalMatch {
					return localMatch.inode, localMatch.uid, nil
				}
				if hasWildcardMatch {
					return wildcardMatch.inode, wildcardMatch.uid, nil
				}
				return 0, 0, ErrNotFound
			case syscall.NLMSG_ERROR:
				err = unpackSocketDiagError(&message)
				if err != nil {
					return 0, 0, err
				}
			case socketDiagByFamily:
				entry, valid := unpackSocketDiagEntry(&message)
				if !valid || (entry.inode == 0 && entry.uid == 0) || entry.source.Port() != source.Port() {
					continue
				}
				if entry.source.Addr() == source.Addr() && (!destination.IsValid() || entry.destination == destination) {
					return entry.inode, entry.uid, nil
				}
				if protocol != syscall.IPPROTO_UDP {
					continue
				}
				if !hasLocalMatch && entry.source.Addr() == source.Addr() {
					hasLocalMatch = true
					localMatch = entry
				}
				if !hasWildcardMatch && entry.source.Addr().IsUnspecified() {
					hasWildcardMatch = true
					wildcardMatch = entry
				}
			}
		}
	}
}

func unpackSocketDiagEntry(msg *syscall.NetlinkMessage) (socketDiagEntry, bool) {
	if len(msg.Data) < socketDiagResponseMinSize {
		return socketDiagEntry{}, false
	}
	data := msg.Data
	var sourceAddr, destinationAddr netip.Addr
	switch data[0] {
	case syscall.AF_INET:
		sourceAddr = netip.AddrFrom4([4]byte(data[8:12]))
		destinationAddr = netip.AddrFrom4([4]byte(data[24:28]))
	case syscall.AF_INET6:
		sourceAddr = netip.AddrFrom16([16]byte(data[8:24])).Unmap()
		destinationAddr = netip.AddrFrom16([16]byte(data[24:40])).Unmap()
	default:
		return socketDiagEntry{}, false
	}
	return socketDiagEntry{
		source:      netip.AddrPortFrom(sourceAddr, binary.BigEndian.Uint16(data[4:6])),
		destination: netip.AddrPortFrom(destinationAddr, binary.BigEndian.Uint16(data[6:8])),
		uid:         binary.NativeEndian.Uint32(data[64:68]),
		inode:       binary.NativeEndian.Uint32(data[68:72]),
	}, true
}

func unpackSocketDiagError(msg *syscall.NetlinkMessage) error {
	if len(msg.Data) < 4 {
		return E.New("netlink message: NLMSG_ERROR")
	}
	errno := int32(binary.NativeEndian.Uint32(msg.Data[:4]))
	if errno == 0 {
		return nil
	}
	if errno < 0 {
		errno = -errno
	}
	sysErr := syscall.Errno(errno)
	switch sysErr {
	case syscall.ENOENT, syscall.ESRCH:
		return ErrNotFound
	default:
		return E.New("netlink message: ", sysErr)
	}
}

func shouldRetrySocketDiag(err error) bool {
	return err != nil && !errors.Is(err, ErrNotFound)
}

func buildProcessPathByUIDCache(uid uint32) (map[uint32][]string, error) {
	files, err := os.ReadDir(pathProc)
	if err != nil {
		return nil, err
	}
	buffer := make([]byte, syscall.PathMax)
	processPaths := make(map[uint32][]string)
	for _, file := range files {
		if !file.IsDir() || !isPid(file.Name()) {
			continue
		}
		info, err := file.Info()
		if err != nil {
			if isIgnorableProcError(err) {
				continue
			}
			return nil, err
		}
		if uid != processPathsAllUsers && info.Sys().(*syscall.Stat_t).Uid != uid {
			continue
		}
		processPath := filepath.Join(pathProc, file.Name())
		fdPath := filepath.Join(processPath, "fd")
		exePath, err := os.Readlink(filepath.Join(processPath, "exe"))
		if err != nil {
			if isIgnorableProcError(err) {
				continue
			}
			return nil, err
		}
		// The kernel appends this marker when the executable was replaced or
		// removed while the process is still running.
		exePath = strings.TrimSuffix(exePath, " (deleted)")
		fds, err := os.ReadDir(fdPath)
		if err != nil {
			continue
		}
		for _, fd := range fds {
			n, err := syscall.Readlink(filepath.Join(fdPath, fd.Name()), buffer)
			if err != nil {
				continue
			}
			inode, ok := parseSocketInode(buffer[:n])
			if !ok {
				continue
			}
			if !slices.Contains(processPaths[inode], exePath) {
				processPaths[inode] = append(processPaths[inode], exePath)
			}
		}
	}
	return processPaths, nil
}

func isIgnorableProcError(err error) bool {
	return os.IsNotExist(err) || os.IsPermission(err)
}

func parseSocketInode(link []byte) (uint32, bool) {
	const socketPrefix = "socket:["
	if len(link) <= len(socketPrefix) || string(link[:len(socketPrefix)]) != socketPrefix || link[len(link)-1] != ']' {
		return 0, false
	}
	var inode uint64
	for _, char := range link[len(socketPrefix) : len(link)-1] {
		if char < '0' || char > '9' {
			return 0, false
		}
		inode = inode*10 + uint64(char-'0')
		if inode > uint64(^uint32(0)) {
			return 0, false
		}
	}
	return uint32(inode), true
}

func isPid(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool {
		return !unicode.IsDigit(r)
	}) == -1
}
