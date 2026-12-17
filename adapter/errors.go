package adapter

import (
	E "github.com/sagernet/sing/common/exceptions"
)

// ErrPacketConnectionRejected reports that an outbound deliberately rejected a
// packet connection instead of failing to establish it, for example VLESS
// Vision rejecting UDP/443 traffic for anti-detection filtering.
//
// Dialers return it wrapped with E.Cause so callers can match it with
// errors.Is while the error text keeps the concrete reason. The
// ConnectionManager drains the inbound packet connection until it stays idle
// before reporting the failure over onClose, so shared inbound packet
// connections (such as TUN or UDP-over-TCP listeners) are not torn down
// immediately while the peer may still be sending packets.
var ErrPacketConnectionRejected = E.New("packet connection rejected")
