package adapter

import (
	"context"
	"net"
	"net/netip"
	"time"

	"github.com/Miku0139oao/sidera-core/common/tlsspoof"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/miekg/dns"
)

type Inbound interface {
	Lifecycle
	Type() string
	Tag() string
}

type TCPInjectableInbound interface {
	Inbound
	ConnectionHandler
}

type UDPInjectableInbound interface {
	Inbound
	PacketConnectionHandler
}

type InboundRegistry interface {
	option.InboundOptionsRegistry
	Create(ctx context.Context, router Router, logger log.ContextLogger, tag string, inboundType string, options any) (Inbound, error)
}

type InboundManager interface {
	Lifecycle
	Inbounds() []Inbound
	Get(tag string) (Inbound, bool)
	Remove(tag string) error
	Create(ctx context.Context, router Router, logger log.ContextLogger, tag string, inboundType string, options any) error
}

// ManagedUser describes the protocol-specific credentials for one inbound user.
// Fields that are not used by a protocol are left empty.
type ManagedUser struct {
	Name     string
	UUID     string
	Password string
	Flow     string
	AlterID  int
}

const (
	ManagedUserCredentialPassword     = "password"
	ManagedUserCredentialUUID         = "uuid"
	ManagedUserCredentialUUIDPassword = "uuid_password"
	ManagedUserPasswordOpaque         = "opaque"
	ManagedUserPasswordBase64         = "base64"
)

// ManagedUserSchema lets management clients render the right credential fields
// without maintaining their own protocol allow-list.
type ManagedUserSchema struct {
	Credential       string
	PasswordEncoding string
	PasswordBytes    int
	Flow             bool
	AlterID          bool
	NoTraffic        bool
}

// ManagedUserService is implemented by inbounds and server endpoints whose
// authentication database can be replaced safely while the service is running.
type ManagedUserService interface {
	Type() string
	Tag() string
	ManagedUserSchema() ManagedUserSchema
	ManagedUsers() []ManagedUser
	UpdateManagedUsers(users []ManagedUser) error
}

// ValidateManagedPasswordUsers rejects users that management clients could not
// address by name, or that could authenticate without a password.
func ValidateManagedPasswordUsers(users []ManagedUser) error {
	names := make(map[string]struct{}, len(users))
	for index, user := range users {
		if user.Name == "" {
			return E.New("missing name for user[", index, "]")
		}
		if user.Password == "" {
			return E.New("missing password for user[", index, "]")
		}
		if _, exists := names[user.Name]; exists {
			return E.New("duplicate name for user[", index, "]: ", user.Name)
		}
		names[user.Name] = struct{}{}
	}
	return nil
}

type InboundContext struct {
	Inbound     string
	InboundType string
	IPVersion   uint8
	Network     string
	Source      M.Socksaddr
	Destination M.Socksaddr
	User        string
	Outbound    string

	// sniffer

	Protocol      string
	Domain        string
	ECHPublicName string
	Client        string
	SniffContext  any
	SnifferNames  []string
	SniffError    error

	// cache

	// Deprecated: implement in rule action
	InboundDetour             string
	LastInbound               string
	OriginDestination         M.Socksaddr
	RouteOriginalDestination  M.Socksaddr
	UDPDisableDomainUnmapping bool
	UDPConnect                bool
	UDPTimeout                time.Duration
	TLSFragment               bool
	TLSFragmentFallbackDelay  time.Duration
	TLSRecordFragment         bool
	TLSSpoof                  string
	TLSSpoofMethod            tlsspoof.Method

	NetworkStrategy     *C.NetworkStrategy
	NetworkType         []C.InterfaceType
	FallbackNetworkType []C.InterfaceType
	FallbackDelay       time.Duration

	DestinationAddresses                []netip.Addr
	DNSResponse                         *dns.Msg
	NamedDNSResponses                   map[string]*dns.Msg
	DestinationAddressMatchFromResponse bool
	SourceGeoIPCode                     string
	GeoIPCode                           string
	ProcessInfo                         *ConnectionOwner
	SourceMACAddress                    net.HardwareAddr
	SourceHostname                      string
	QueryType                           uint16
	FakeIP                              bool
	PreMatch                            bool

	// rule cache

	IPCIDRMatchSource bool
	IPCIDRAcceptEmpty bool

	SourceAddressMatch           bool
	SourcePortMatch              bool
	DestinationAddressMatch      bool
	DestinationPortMatch         bool
	DidMatch                     bool
	IgnoreDestinationIPCIDRMatch bool
}

func (c *InboundContext) ResetRuleCache() {
	c.IPCIDRMatchSource = false
	c.IPCIDRAcceptEmpty = false
	c.ResetRuleMatchCache()
}

func (c *InboundContext) ResetRuleMatchCache() {
	c.SourceAddressMatch = false
	c.SourcePortMatch = false
	c.DestinationAddressMatch = false
	c.DestinationPortMatch = false
	c.DidMatch = false
}

func (c *InboundContext) DNSResponseAddressesForMatch() []netip.Addr {
	return DNSResponseAddresses(c.DNSResponse)
}

func DNSResponseAddresses(response *dns.Msg) []netip.Addr {
	if response == nil || response.Rcode != dns.RcodeSuccess {
		return nil
	}
	addresses := make([]netip.Addr, 0, len(response.Answer))
	for _, record := range response.Answer {
		addresses = AppendDNSRecordAddresses(addresses, record)
	}
	return addresses
}

func AppendDNSRecordAddresses(addresses []netip.Addr, rawRecord dns.RR) []netip.Addr {
	switch record := rawRecord.(type) {
	case *dns.A:
		addr := M.AddrFromIP(record.A)
		if addr.IsValid() {
			addresses = append(addresses, addr)
		}
	case *dns.AAAA:
		addr := M.AddrFromIP(record.AAAA)
		if addr.IsValid() {
			addresses = append(addresses, addr)
		}
	case *dns.HTTPS:
		for _, value := range record.SVCB.Value {
			switch hint := value.(type) {
			case *dns.SVCBIPv4Hint:
				for _, ip := range hint.Hint {
					addr := M.AddrFromIP(ip).Unmap()
					if addr.IsValid() {
						addresses = append(addresses, addr)
					}
				}
			case *dns.SVCBIPv6Hint:
				for _, ip := range hint.Hint {
					addr := M.AddrFromIP(ip)
					if addr.IsValid() {
						addresses = append(addresses, addr)
					}
				}
			}
		}
	}
	return addresses
}

type inboundContextKey struct{}

func WithContext(ctx context.Context, inboundContext *InboundContext) context.Context {
	return context.WithValue(ctx, (*inboundContextKey)(nil), inboundContext)
}

func ContextFrom(ctx context.Context) *InboundContext {
	metadata := ctx.Value((*inboundContextKey)(nil))
	if metadata == nil {
		return nil
	}
	return metadata.(*InboundContext)
}

func ExtendContext(ctx context.Context) (context.Context, *InboundContext) {
	var newMetadata InboundContext
	if metadata := ContextFrom(ctx); metadata != nil {
		newMetadata = *metadata
	}
	return WithContext(ctx, &newMetadata), &newMetadata
}

func OverrideContext(ctx context.Context) context.Context {
	if metadata := ContextFrom(ctx); metadata != nil {
		newMetadata := *metadata
		return WithContext(ctx, &newMetadata)
	}
	return ctx
}
