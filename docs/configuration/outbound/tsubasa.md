### Structure

```json
{
  "type": "tsubasa",
  "tag": "tsubasa-out",

  "server": "127.0.0.1",
  "server_port": 15300,
  "password": "hello",
  "paths": 1,
  "mtu": 1452,
  "fec": false,
  "obfs": false,
  "obfs_prefix": "none",

  ... // Dial Fields
}
```

### Fields

#### server

==Required==

The server address.

#### server_port

==Required==

The server port.

#### password

==Required==

The shared password.

#### paths

The number of UDP paths (sockets) the session uses, from 1 to 16.

`1` is used by default.

#### mtu

The largest UDP payload placed on the wire, from 1200 to 65507.

`1452` is used by default.

#### fec

Add forward error correction repair packets to stream packets.

Disabled by default.

#### obfs

Wrap packets in the Tsubasa obfuscation layer. A Tsubasa 312.25 or newer server answers in what the client uses and needs no matching option.

Disabled by default.

#### obfs_prefix

The prefix of the obfuscation layer.

One of: `none`, `tls`

`none` is used by default.

`tls` requires `obfs` to be enabled. The server accepts either prefix.

#### network

Enabled networks

One of `tcp` `udp`.

Both are enabled by default.

### Server

Requires a Tsubasa v2 (310 generation or later) server started with streams, such as `tsubasa-tun -streams`. TCP connections are opened as reliable streams; UDP datagrams are carried on streams to `udp:` destinations and require the server to announce datagram support. Each UDP datagram must fit in one tunnel packet (roughly `mtu` minus the tunnel, stream and 64 bytes of datagram overhead) and is not retransmitted unless repaired by FEC; raise `mtu` when the path carries larger UDP payloads.

### Dial Fields

See [Dial Fields](/configuration/shared/dial/) for details.
