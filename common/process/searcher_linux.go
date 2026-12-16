//go:build linux && !android

package process

import (
	"context"
	"errors"
	"net/netip"
	"syscall"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/log"
	E "github.com/sagernet/sing/common/exceptions"
)

var _ Searcher = (*linuxSearcher)(nil)

type linuxSearcher struct {
	logger           log.ContextLogger
	diagConns        [4]*socketDiagConn
	processPathCache *uidProcessPathCache
}

func NewSearcher(config Config) (Searcher, error) {
	searcher := &linuxSearcher{
		logger:           config.Logger,
		processPathCache: newUIDProcessPathCache(time.Second),
	}
	for _, family := range []uint8{syscall.AF_INET, syscall.AF_INET6} {
		for _, protocol := range []uint8{syscall.IPPROTO_TCP, syscall.IPPROTO_UDP} {
			searcher.diagConns[socketDiagConnIndex(family, protocol)] = newSocketDiagConn(family, protocol)
		}
	}
	return searcher, nil
}

func (s *linuxSearcher) ResetCache() {
	s.processPathCache.cache.Purge()
}

func (s *linuxSearcher) Close() error {
	var errs []error
	for _, conn := range s.diagConns {
		if conn == nil {
			continue
		}
		errs = append(errs, conn.Close())
	}
	return E.Errors(errs...)
}

func (s *linuxSearcher) FindProcessInfo(ctx context.Context, network string, source netip.AddrPort, destination netip.AddrPort) (*adapter.ConnectionOwner, error) {
	inode, uid, err := s.resolveSocketByNetlink(network, source, destination)
	if err != nil {
		return nil, err
	}
	processInfo := &adapter.ConnectionOwner{
		UserId: int32(uid),
	}
	processPaths, err := s.processPathCache.findProcessPaths(inode, uid)
	if err != nil {
		s.logger.DebugContext(ctx, "find process path: ", err)
	} else {
		processInfo.ProcessPaths = processPaths
		if len(processPaths) > 0 {
			processInfo.ProcessPath = processPaths[0]
		}
	}
	return processInfo, nil
}

func (s *linuxSearcher) querySocketDiagFamily(family, protocol uint8, source netip.AddrPort, destination netip.AddrPort) (inode, uid uint32, err error) {
	conn := s.diagConns[socketDiagConnIndex(family, protocol)]
	if conn == nil {
		return 0, 0, E.New("missing socket diag connection for family=", family, " protocol=", protocol)
	}
	if destination.IsValid() && source.Addr().BitLen() == destination.Addr().BitLen() {
		inode, uid, err = conn.query(source, destination)
		if err == nil {
			return inode, uid, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return 0, 0, err
		}
	}
	return dumpSocketDiag(family, protocol, source, destination)
}

func (s *linuxSearcher) resolveSocketByNetlink(network string, source netip.AddrPort, destination netip.AddrPort) (inode, uid uint32, err error) {
	source = netip.AddrPortFrom(source.Addr().Unmap(), source.Port())
	destination = netip.AddrPortFrom(destination.Addr().Unmap(), destination.Port())
	family, protocol, err := socketDiagSettings(network, source)
	if err != nil {
		return 0, 0, err
	}
	inode, uid, err = s.querySocketDiagFamily(family, protocol, source, destination)
	if err == nil || !errors.Is(err, ErrNotFound) || !source.Addr().Is4() {
		return inode, uid, err
	}
	// A dual-stack IPv6 socket connected to an IPv4 endpoint (for example from
	// Java or .NET) is listed in the AF_INET6 table with the v4-mapped local
	// address, so retry there with mapped endpoints before giving up.
	mappedSource := netip.AddrPortFrom(netip.AddrFrom16(source.Addr().As16()), source.Port())
	var mappedDestination netip.AddrPort
	if destination.IsValid() && destination.Addr().Is4() {
		mappedDestination = netip.AddrPortFrom(netip.AddrFrom16(destination.Addr().As16()), destination.Port())
	}
	return s.querySocketDiagFamily(syscall.AF_INET6, protocol, mappedSource, mappedDestination)
}
