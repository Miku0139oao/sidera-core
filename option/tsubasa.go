package option

type TsubasaOutboundOptions struct {
	DialerOptions
	ServerOptions
	Password   string      `json:"password"`
	Paths      int         `json:"paths,omitempty"`
	MTU        int         `json:"mtu,omitempty"`
	FEC        bool        `json:"fec,omitempty"`
	Obfs       bool        `json:"obfs,omitempty"`
	ObfsPrefix string      `json:"obfs_prefix,omitempty" enum:"none,tls"`
	Network    NetworkList `json:"network,omitempty"`
}
