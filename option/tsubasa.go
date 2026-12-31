package option

import "github.com/sagernet/sing/common/json/badoption"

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

type TsubasaInboundOptions struct {
	ListenOptions
	Password     string             `json:"password"`
	MTU          int                `json:"mtu,omitempty"`
	FEC          bool               `json:"fec,omitempty"`
	Obfs         bool               `json:"obfs,omitempty"`
	ObfsPrefix   string             `json:"obfs_prefix,omitempty" enum:"none,tls"`
	ConnWindow   int64              `json:"conn_window,omitempty"`
	StreamWindow int64              `json:"stream_window,omitempty"`
	IdleTimeout  badoption.Duration `json:"idle_timeout,omitempty"`
	MaxSessions  int                `json:"max_sessions,omitempty"`
}
