# Upstream Baselines

Sidera Core is an independent project. Upstream trees are historical and interoperability references, not release or CI parents.

CI and release binaries use official Go (`actions/setup-go`). They do not patch Go from MetaCubeX or ship Windows 7 / macOS 10.13 compatibility toolchains.

Sidera Core pins upstream revisions so compatibility targets remain reproducible.

| Project | Role | Stable baseline | Development snapshot |
| --- | --- | --- | --- |
| SagerNet/sing-box | Initial architecture and implementation base | v1.13.14 | `f60f3728ce618d97abb59ead8d7059df984ea1a0` |
| XTLS/Xray-core | Interoperability reference and selected MPL-2.0 ports | v26.3.27 | `6e3322d219140a025285ded1114fe17a5edb74d8` |
| sagernet/cronet-go | Naive outbound native library builder | pin in `.github/CRONET_GO_VERSION` | `617d38f41f935b46a68f550d9add2e38abb3f168` |

Naive/musl release jobs fetch that exact Cronet commit and its pinned
`naiveproxy` submodule. That is a build dependency, not a parent project. A
Sidera-owned mirror can be added later; do not drop naive outbound without a
product decision.

Release workflows pin third-party GitHub Actions to full commit SHA values and
pin the `ghr` uploader revision. Updating a pin requires reviewing its diff and
recording the new immutable revision in the same change. Release provenance is
valid only when the source tag resolves to the attested commit, the checkout is
clean (including untracked files), and every published artifact is listed in a
sorted `SHA256SUMS`; see `release/RELEASE.md`.

## Ported Fixes (2026-11-27)

The baselines stay pinned; no upstream rebase is taken. `SagerNet/sing-box`
v1.14.4 is 524 commits ahead of the f60f3728 snapshot and would force Go 1.25.5
plus the sing 0.9.x / sing-tun 0.9.x / quic-go 0.61 / sing-quic 0.7.x /
sing-mux 0.3.10 dependency lines onto this fork's diverged code. The fork keeps
`go 1.24.7` and sing v0.8.12, and ports individual fixes instead. Xray v26.11.9
changes REALITY only for the Go 1.26 crypto/mldsa migration and server-side
`SuppressCloseNotify`; there is no client handshake change, so the v26.3.27
baseline and 6e3322d snapshot stay pinned.

Ported in this batch (upstream commit -> Sidera destination):

- db4e5da7 (DNS address-filter ordering) -> `dns/client.go`: stale rejected
  cache hits start the background refresh before the rejection is returned.
- 9be5fcf4 (dial contexts cancelled while connections are in use) ->
  `common/dialer/tfo.go`, `common/httpclient/http3_transport.go`,
  `protocol/cloudflare/inbound.go`, `protocol/group/urltest.go`,
  `transport/v2rayhttp/client.go`, `transport/v2raygrpclite/client.go`,
  `transport/v2raygrpc/client.go`. The `route/network.go` hunk does not apply:
  this fork's `NetworkManager` has no update/notify model, and the fork's conns
  already cancel on `Close`. Dependency bumps from the commit are not taken.
- 18b03170 (HTTP/2 transport races) -> `transport/v2rayhttp/client.go`
  (`common.TypedValue` round tripper) and `transport/v2rayhttp/conn.go`
  (`baderror.WrapH2` on the readiness error). The sing/sing-mux bumps are not
  taken.
- 37bddc91 (packet handshake-failure close handler) -> `route/conn.go`.
- 0d264e4e + 19f57607 (IP-literal sniffing) -> `common/sniff/tls.go`,
  `common/sniff/http.go`.
- 60f0a036 (half-close through connection wrappers) ->
  `common/badtls/read_wait.go`, `common/tls/reality_client.go`,
  `common/tls/reality_server.go`, `route/conn.go`. The sing bump is not taken;
  pinned sing already has `UnwrapCountWriter`.
- 288411b0 (missing interface monitor) ->
  `route/rule/rule_default_interface_address.go`,
  `route/rule/rule_network_interface_address.go`,
  `dns/transport/dhcp/dhcp.go`, `protocol/direct/outbound.go`.
- f260e771 (unbounded allocations on untrusted binary data) ->
  `adapter/experimental.go`, `common/srs/binary.go`,
  `common/srs/ip_set.go`, `common/srs/ip_cidr.go`,
  `common/geosite/reader.go`, `experimental/libbox/profile_import.go`.
- e6b7c6ca (rule-set cache invalidation on URL change) ->
  `adapter/experimental.go`, `route/rule/rule_set_remote.go`
  (`SavedBinary` format version 2 with `URLHash`).
- 42f487bd (IPv6 literal hosts) -> `dns/transport/https.go`,
  `dns/transport/quic/http3.go`, `common/tls/reality_client.go`,
  `transport/v2rayhttp/client.go`, `transport/v2rayhttpupgrade/client.go`.
  The HTTP/3 dial keeps `quic.DialEarly` because the pinned quic-go v0.59
  predates `DialEarlyConn`; the TLS config and h3 ALPN wiring match upstream.
- 52f9bad0 (protocol input validation, remaining hunks) ->
  `protocol/naive/inbound.go`, `transport/v2rayhttpupgrade/server.go`,
  `transport/openconnect/device_system_stack.go`,
  `transport/openvpn/device_system_stack.go`,
  `dns/transport/fakeip/fakeip.go`, `protocol/tailscale/dns_transport.go`.
  The ja3 and sniff/quic hunks were already implemented here.
- 83aec422 (hijacked DNS handshake report) -> `route/dns.go`.
- a8091761 (hijacked DNS process info) -> `route/dns.go`.
- 94ae1619 (resolver discovery queries) -> `dns/router.go`.
- 78afbb2e (DNS dedup timeouts) -> `dns/client.go`.
- 0dd17d78 (DNS response headroom) -> `dns/client_truncate.go`,
  `protocol/dns/handle.go`, `route/dns.go`, `service/resolved/service.go`.
- 7b1d7e1c (tls_fragment empty write) needs no port: `common/tlsfragment`
  already forwards empty writes without consuming the ClientHello opportunity.

Evaluated but deliberately not ported in this batch, because they need
dedicated interop testing or a cross-layer redesign:

- 67348575 (fakeip UDP reply address mapping): new NAT-conn behavior; needs
  full-cone/QUIC interop coverage.
- 54c60dc7 (DHCP DNS search-domain expansion): resolver semantics, and this
  fork uses a per-state search list.
- 5372a195 (URL-test failover for routed connections): changes the connection
  manager signature and Box wiring.
- 154d74b7 / 42cae14c (Apple TLS read-wait sizing and engine leak):
  platform-specific, not testable in this environment.
- f50ca224 (HTTP/2 transport reset): applies only after a Go 1.27 upgrade.

If the Xray pin is ever updated, bump the development snapshot together with
the stable tag and re-run REALITY client-version interop.

## Go 1.27.3 Toolchain and Ported Fixes (2026-12-16)

The fork moved to the Go 1.27.3 toolchain with the matching sing 0.9.x
dependency line (`sing` v0.9.5-0.20260917142815-f37989cadbf0, `sing-tun`
v0.9.7-0.20261103032840-7ac0256fa09d, `sing-mux` v0.3.6, `sing-vmess`
v0.2.9-0.20261019223527-a0c58542bd9d, `quic-go` v0.59.0-sing-box-mod.4,
`tailscale` v1.92.4-sing-box-1.13-mod.10, `utls` v1.8.7, `x/net` v0.57.0)
and dropped the `tlsunsafeekm=1` workaround. This supersedes the 2026-11-27
decision to stay on `go 1.24.7` and sing v0.8.12; the baselines table above
remains as the historical fork lineage.

Audited ranges: `SagerNet/sing-box` `v1.14.4..testing` (`a5eca4d79c`, 377
commits, including stable `4ccdca6c6`) and `XTLS/Xray-core`
`v26.11.9..main` (`d0a99089`, 75 commits). Of 143 verified upstream fixes,
113 were selected for porting (112 changed here; Xray `8c7447fd2d` is already
satisfied by the existing port of sing-box `3d071e6e41`), 6 were covered by
other ports or twins, and 24 were deferred (listed below). The remaining
upstream commits did not apply to this fork's code base or design.

Ported in this batch (upstream commit -> Sidera destination):

### DNS

- dfc2204298 (Fix sniffers clearing reverse mapped domain) -> `common/sniff/http.go`, `common/sniff/http_test.go`, `common/sniff/quic.go`, `common/sniff/quic_domain_test.go`, `common/sniff/tls.go`, `common/sniff/tls_test.go`
- d553a29433 (Fix DNS reverse mapping pollution and ECH public name matching) -> `adapter/dns.go`, `adapter/inbound.go`, `adapter/inbound_addresses_test.go`, `common/dialer/dialer.go`, `common/sniff/quic.go`, `common/sniff/quic_domain_test.go`, `common/sniff/tls.go`, `common/sniff/tls_test.go`, `common/tls/ech.go`, `common/tls/ech_test.go`, `dns/router.go`, `dns/router_reverse_mapping_test.go`, `experimental/clashapi/dns.go`, `route/route.go` [cumulative port also covering 7a9660846b, 61977994c3 and f2816c2582]
- 3d071e6e41 (Fix concurrent DNS writes corrupting shared connections) -> `dns/transport/multiplexer.go`, `dns/transport/multiplexer_write_lock_test.go`, `protocol/dns/handle.go`, `protocol/dns/handle_test.go`, `protocol/dns/outbound.go`, `route/dns.go`, `service/resolved/service.go`
- 67e6c92cda (Complete DNS outbound lazy handshakes and remove SOCKS/HTTP handshake timeouts) -> `protocol/dns/outbound.go`, `protocol/dns/outbound_test.go`
- eacdf91f16 (Fix DNS response truncation sharing records and background refresh polluting cache) -> `dns/client.go`, `dns/client_refresh_test.go`
- 878a861e3f (Fix reversed order of cached sniff payloads) -> `protocol/dns/handle.go`, `protocol/dns/handle_order_test.go`
- e2008d6b7d (Always compress DNS responses) -> `dns/client_truncate.go`, `dns/client_truncate_test.go`, `protocol/dns/handle.go`, `protocol/tailscale/endpoint.go`
- 08d57c1500 (Fix UDP/QUIC sniffing resource exhaustion and multi-record TLS sniffing) -> `common/sniff/quic.go`, `common/sniff/quic_domain_test.go`, `common/sniff/tls.go`, `common/sniff/tls_test.go`, `route/route.go`
- cdbfceafd1 (dns: Fix completed race rule blocked by earlier armed rule) -> `dns/router.go`, `dns/router_race_test.go`
- 4d6bcb1a5b (Validate DNS server references when creating box) -> `box.go`, `box_validation_test.go`, `dns/router.go`, `dns/router_validate_test.go`, `route/router.go`, `route/router_validate_test.go`
- 952641bbb6 (Fix missing DNS exchange failure logs) -> `dns/router.go`, `dns/router_exchange_log_test.go`
- 04b42a8123 (Fix DNS connection setup blocking TUN packet processing) -> `dns/transport/multiplexer.go`, `dns/transport/multiplexer_async_dial_test.go`, `dns/transport/multiplexer_write_lock_test.go`
- a0bd909429 (Fix concurrent DNS request packing mutating shared message) -> `dns/transport/https.go`, `dns/transport/message_copy_test.go`, `dns/transport/quic/http3.go`, `dns/transport/tcp.go`, `dns/transport/udp.go`, `experimental/libbox/dns.go`
- b64a231dc8 (Fix mDNS queries waiting for the whole DNS timeout) -> `dns/transport/mdns/mdns.go`
- e027a77e6f (Fix systemd-resolved D-Bus connection lifecycle) -> `dns/transport/local/local_resolved_linux.go`, `service/resolved/service.go`, `dns/transport/local/local_resolved_linux_test.go`
- 298d6b7e36 (Fix DHCP DNS state leaking across networks and sticking on transient failures) -> `dns/transport/dhcp/dhcp.go`, `dns/transport/dhcp/dhcp_test.go`
- 501d2aa8e3 (Preserve valid DHCP DNS state across network resets and track bound interfaces) -> `dns/transport/dhcp/dhcp.go`, `dns/transport/dhcp/dhcp_test.go`
- 0964977b76 (Fix FakeIP store validation, reset locking and reverse entry cleanup) -> `dns/transport/fakeip/fakeip.go`, `dns/transport/fakeip/fakeip_test.go`, `dns/transport/fakeip/store.go`, `experimental/cachefile/fakeip.go`, `experimental/cachefile/fakeip_test.go`, `experimental/clashapi/cache.go`, `experimental/clashapi/cache_test.go`

### TLS, sniffers, certificates and uTLS

- f41c2e62ca (Fix public key verification with empty certificate chain) -> `common/tls/std_server.go`, `common/tls/std_server_test.go`
- b56c82600a (Fix inbound TLS client authentication bypass and certificate hot-reload race) -> `common/tls/reality_server.go`, `common/tls/reality_server_test.go`, `common/tls/std_server.go`, `common/tls/std_server_auth_test.go`
- 1011659782 (Fix ALPN negotiation for inbounds with ACME) -> `common/tls/acme.go`, `common/tls/acme_stub.go`, `common/tls/acme_test.go`, `common/tls/std_server.go`, `common/tls/std_server_alpn_test.go`
- 92724ee548 (Drop Edge 85 and iOS 14 from random uTLS fingerprint) -> `common/tls/utls_client.go`, `common/tls/utls_fingerprint_test.go` [also covers Xray b1dfdf25e7]
- 39501357a5 (Stop removing X25519MLKEM768 from reality ClientHello) -> `common/tls/utls_client.go`, `common/tls/utls_fingerprint_test.go`
- ac752224f6 (Fix uTLS ALPS extension mismatch) -> `common/tls/utls_alps_test.go`, `common/tls/utls_client.go` [also covers Xray 167a1b1a00]
- 3c35bc8241 (Fix DNS sniffer matching non-DNS packets) -> `common/sniff/dns.go`, `common/sniff/dns_test.go`
- 83a544a40a (Fix WireGuard handshakes misidentified as BitTorrent) -> `common/sniff/bittorrent.go`, `common/sniff/bittorrent_test.go`
- 25d6a21f75 (Use configured time and root pool in reality client) -> `common/tls/reality_client.go`, `common/tls/reality_client_test.go`
- 4286dc615d (Run REALITY verification failure fallback asynchronously) -> `common/httpclient/helpers.go`, `common/tls/client.go`, `common/tls/reality_client.go`, `common/tls/reality_client_test.go`, `protocol/shadowtls/outbound.go`, `transport/v2raygrpc/client.go`, `transport/v2raygrpc/tls_credentials.go`
- b2dc806b0d (Fix IP address SANs in generated TLS certificates) -> `common/tls/mkcert.go`, `common/tls/mkcert_test.go`
- 3b4ea5cc83 (Fix CGO write barrier crash in Darwin certificate anchors) -> `common/certificate/store_darwin.go`, `common/certificate/store_darwin_test.go`
- b954b3563f (Fix TLS fragmentation after HelloRetryRequest) -> `common/tlsfragment/conn.go`, `common/tlsfragment/conn_test.go`, `common/tlsfragment/index.go`
- 593b9b2e6b (Fix record type width in badtls writeRecordLocked) -> `common/badtls/raw_conn.go`, `common/badtls/registry.go`, `common/badtls/registry_utls.go`, `common/ktls/ktls_linux.go`, `common/ktls/ktls_write.go`
- cb3b7a7c4b (Fix kTLS read waiter disconnecting on TLS 1.3 session tickets) -> `common/ktls/ktls.go`, `common/ktls/ktls_read_wait.go`

### Common networking, listeners, dialers, process lookup and HTTP

- f989700103 (Fix interface binding in network namespaces) -> `common/dialer/default.go`, `common/listener/listener.go`, `common/listener/listener_interface_test.go`, `common/listener/listener_tcp.go`, `common/listener/listener_udp.go`
- e3ca1835ae (Rebind interface-bound listeners when the interface is recreated) -> `common/listener/listener.go`, `common/listener/listener_interface_test.go`, `common/listener/listener_tcp.go`, `common/listener/listener_udp.go`
- ef3c5a4f0a (Fix listener interface follow race and oversized UDP write errors) -> `common/listener/listener_udp.go`, `common/listener/listener_udp_test.go`
- 3f0958bf58 (Fix read loops spinning on persistent errors) -> `common/listener/listener_tcp.go`, `common/listener/listener_tcp_loop_test.go`, `protocol/bridge/backend_linux.go`, `protocol/bridge/backend_read_error_test.go`
- 4ef3432c0d (Fix Linux process search matching the wrong socket) -> `common/process/searcher_android.go`, `common/process/searcher_linux.go`, `common/process/searcher_linux_shared.go`, `common/process/socket_diag_linux_test.go`, `common/process/searcher_linux_shared_test.go`, `common/process/searcher_linux_test.go`
- xray 36112cd886 (Routing: Fix process for Linux IPv4-mapped sockets (#7414)) -> `common/process/searcher_linux.go`, `common/process/searcher_linux_shared.go`, `common/process/searcher_linux_test.go`
- 0265f31f84 (Fix Linux process path lookup after privilege drop) -> `common/process/searcher_linux_shared.go`, `common/process/searcher_linux_shared_test.go`
- 895293e572 (Report every process sharing a socket in Linux process search) -> `adapter/platform.go`, `common/process/searcher_linux.go`, `common/process/searcher_linux_shared.go`, `common/process/searcher_linux_shared_test.go`, `common/process/searcher_linux_test.go`, `common/process/socket_diag_linux_test.go`, `route/process_cache.go`, `route/rule/rule_item_process_name.go`, `route/rule/rule_item_process_path.go`, `route/rule/rule_item_process_path_regex.go`, `route/rule/rule_item_process_test.go`
- f5e92e18b2 (Fix process path of replaced executables on Linux) -> `common/process/searcher_linux_shared.go`, `common/process/searcher_linux_test.go`, `service/resolved/resolve1.go`
- 758708747a (Fix dialing IPv6 link-local addresses without zone) -> `common/dialer/default.go`, `common/dialer/default_link_local_test.go`, `common/dialer/default_parallel_interface.go`
- ddf3d10b19 (Fix disabled UDP domain unmapping ignored by direct outbound) -> `common/dialer/resolve.go`, `common/dialer/resolve_test.go`, `protocol/direct/outbound.go`, `protocol/direct/outbound_packet_test.go`
- 0e281b1049 (Fix IPv6 outbound connections ignoring tcp_multi_path) -> `common/dialer/default.go`, `common/dialer/default_tcp_multipath_test.go`
- d17f68f626 (Fix STUN test when server address is an IP literal) -> `common/stun/stun.go`, `common/stun/stun_test.go`
- 4ade5227a7 (Apply UDP socket buffer size to inbound listeners) -> `common/listener/listener_udp.go`, `common/listener/socket_buffer_bsd.go`, `common/listener/socket_buffer_other.go`, `common/listener/socket_buffer_unix_test.go`, `common/listener/socket_buffer_windows_test.go`, `constant/network.go`
- 00b46cef71 (Fix protocol input validation) -> `common/srs/binary.go`, `common/srs/validation_test.go`
- f82c724b3d (Drop direct outbound UDP packets to unresolved domains) -> `protocol/direct/outbound.go`, `protocol/direct/outbound_packet_test.go`

### Protocols (inbounds/outbounds/group)

- 0c4e55ab86 (Fix tor outbound blocking startup until bootstrap completes) -> `protocol/tor/outbound.go`, `protocol/tor/outbound_test.go`
- fe485b5d25 (Fix tor process killed before halt on close) -> `protocol/tor/outbound.go`
- ef408a1e10 (Fix vless and trojan crash when TLS is disabled) -> `protocol/trojan/outbound.go`, `protocol/trojan/outbound_test.go`, `protocol/vless/outbound.go`, `protocol/vless/outbound_test.go`
- 0b70cbeb5d (Fix cloudflared origin responses delimited by connection close) -> `protocol/cloudflare/inbound.go`, `protocol/cloudflare/inbound_origin_close_test.go`, `protocol/cloudflare/inbound_route_context_test.go`
- 1a4d6eb14a (Fix authenticated user propagation through inbound detours) -> `protocol/anytls/inbound.go`, `protocol/anytls/inbound_test.go`, `protocol/http/inbound.go`, `protocol/mixed/inbound.go`, `protocol/shadowsocks/inbound.go`, `protocol/shadowsocks/inbound_multi.go`, `protocol/shadowsocks/inbound_relay.go`, `protocol/shadowsocks/inbound_user_test.go`, `protocol/shadowtls/inbound.go`, `protocol/socks/inbound.go`, `protocol/socks/inbound_user_test.go`, `protocol/http/inbound_user_test.go`, `protocol/mixed/inbound_user_test.go`, `protocol/anytls/inbound_user_test.go`, `protocol/shadowtls/inbound_user_test.go`
- 2b45ea59bd (Fix missing handshake timeout in SSH outbound) -> `protocol/ssh/outbound.go`, `protocol/ssh/outbound_test.go`
- 586b48065c (Fix link-local destinations rejected as TUN loopback) -> `protocol/direct/outbound.go`, `protocol/direct/outbound_test.go`
- 5ac9b57f2c (Fix HTTP inbounds aborting connections after error responses) -> `protocol/http/inbound.go`, `protocol/http/inbound_test.go`, `protocol/mixed/inbound.go`, `protocol/mixed/inbound_test.go`
- 7d4e3214ee (Fix Shadowsocks inbound detours) -> `protocol/shadowsocks/inbound.go`, `protocol/shadowsocks/inbound_user_test.go`, `test/inbound_detour_test.go`
- c7f675a68b (Apply handshake timeout to ShadowTLS v3 standard TLS handshake) -> `protocol/shadowtls/outbound.go`, `protocol/shadowtls/outbound_test.go`
- d190091d82 (Fix Naive inbound handling of GET and HEAD requests) -> `protocol/naive/inbound.go`, `protocol/naive/inbound_test.go`
- 515a73e4ee (Fix selector not interrupting routed connections) -> `protocol/group/selector.go`, `protocol/group/selector_test.go`
- ca7216a381 (Fix UDP domain destination lost in outbound groups) -> `common/interrupt/conn.go`, `common/interrupt/group.go`, `common/interrupt/group_test.go`
- c90ccd7535 (Reject duplicate tags in outbound groups) -> `protocol/group/duplicate_tags_test.go`, `protocol/group/selector.go`, `protocol/group/urltest.go`
- 0d7fae13bc (Fix process search for socks UDP associate) -> `protocol/mixed/inbound.go`, `protocol/mixed/inbound_udp_test.go`, `protocol/socks/inbound.go`, `protocol/socks/inbound_udp_test.go`
- 37fffa325b (Fix URLTest selection and idle connection references) -> `protocol/group/urltest.go`, `protocol/group/urltest_history_test.go`
- xray 5d8b20239f (VLESS outbound: Better UDP/443 dropping (#7467)) -> `protocol/group/urltest.go`, `protocol/group/urltest_packet_test.go`, `protocol/vless/outbound.go`, `protocol/vless/outbound_packet_test.go`, `adapter/errors.go`, `protocol/group/selector_test.go`, `route/conn.go`, `route/conn_packet_reject_test.go`

### Tailscale, bridge and redirect endpoints

- 6a8ad09383 (Fix Tailscale endpoint not rebinding after network changes) -> `protocol/tailscale/endpoint.go`
- 810351fd03 (Fix Tailscale inbound UDP idle timeout being applied by the router) -> `protocol/tailscale/endpoint.go`, `protocol/tailscale/endpoint_test.go`
- b1daa1ce06 (Fix bridge IPv6 forwarding purging SLAAC default routes) -> `protocol/bridge/netfilter_linux.go`
- a06e5fabea (Fix bridge IPv4 forwarding on Android cellular networks) -> `protocol/bridge/backend_linux.go`, `protocol/bridge/netfilter_linux.go`, `protocol/bridge/service_linux.go`
- b3548ad89d (Fix tproxy packet writer leaking sockets) -> `protocol/redirect/tproxy.go`, `protocol/redirect/tproxy_test.go`

### WireGuard / OpenVPN / OpenConnect / system devices

- 6df1274519 (Fix WireGuard detour bind stalling until device wake) -> `transport/wireguard/client_bind.go`, `transport/wireguard/client_bind_test.go`
- fe7d9661e4 (Fix WireGuard detour bind dropping packets from other peer addresses) -> `transport/wireguard/client_bind.go`, `transport/wireguard/client_bind_test.go`, `transport/wireguard/endpoint.go`
- ce2448e1a9 (Fix WireGuard TCP keepalive overriding the default interval) -> `transport/wireguard/device_stack_gonet.go` [also covers twin 5dd9f13d9c]
- 4a332308a5 (Fix WireGuard recovery after a failed resume or rebind) -> `transport/wireguard/endpoint.go`, `transport/wireguard/endpoint_test.go`
- a97a22a698 (Fix system VPN interface naming and recovery after failed reconfiguration; covers twin 8468b5a289) -> `transport/device/tun.go`, `transport/device/tun_windows_test.go`, `transport/openconnect/device.go`, `transport/openconnect/device_system.go`, `transport/openconnect/device_system_stack.go`, `transport/openconnect/device_system_test.go`, `transport/openvpn/device.go`, `transport/openvpn/device_system.go`, `transport/openvpn/device_system_stack.go`, `transport/openvpn/device_system_test.go`, `transport/wireguard/device_system.go`, `transport/device/tun_test.go` [also covers twin 8468b5a289 and 472c4f6f1/c02145b36/4da1b2ac06]
- a9c21da539 (Close UDP sockets when endpoint addresses change; covers twin 528d8fd3db) -> `transport/openconnect/device_stack.go`, `transport/openconnect/device_stack_test.go`, `transport/openvpn/device_stack.go`, `transport/openvpn/device_stack_test.go` [also covers twin 528d8fd3db]
- b3a6dcda5f (wireguard: Fix system device configures DNS for interface) -> `transport/wireguard/device_system.go`
- be54f9afef (endpoint: Drop packets to non-IP destinations) -> `common/iponly/conn.go`, `common/iponly/conn_test.go`

### Routing and rule-sets

- adf73b68ca (Track process rules in updated rule-sets) -> `route/process_cache.go`, `route/router.go`, `route/router_rule_set_process_test.go`
- bb9fdd5cf1 (Fix legacy route wrappers leaking on routing errors) -> `route/route.go`, `route/route_legacy_wrapper_test.go`
- c95deb2ee8 (Fix rule-set startup ordering and close races) -> `route/router.go`, `route/router_rule_set_startup_test.go`, `route/rule/rule_item_rule_set.go`, `route/rule/rule_item_rule_set_test.go`
- 46af2314fa (Wait for client payload before kicking early conn handshake) -> `route/conn.go`, `route/conn_payload_handshake_test.go`
- 6db3f11263 (Fix neighbor table going stale after netlink receive overrun) -> `experimental/libbox/neighbor_linux.go`, `route/neighbor_resolver_linux.go`, `route/neighbor_table_linux.go`
- 88920c9fba (Fix hijack-dns not closing finished TCP connections) -> `route/dns.go`, `route/dns_hijack_stream_test.go`
- 9e0a6a3931 (Validate route rule outbounds when creating box) -> `adapter/outbound/manager.go`, `adapter/outbound/manager_test.go`, `box.go`, `box_route_rule_validation_test.go`, `route/router.go`
- f909997082 (Fix bypass with outbound not bypassing in pre-match) -> `adapter/router.go`, `route/prematch_bypass_test.go`, `route/route.go`
- 8d0500eded (Fix auto redirect pre-match and L3 forwarding) -> `route/prematch_reject_test.go`, `route/route.go`
- b6fc3a4863 (Remove unimplemented direct rule action) -> `constant/rule.go`, `docs/schema.json`, `option/rule_action.go`, `option/rule_action_test.go`, `route/rule/rule_action.go`, `route/rule/rule_default.go`

### Services, daemon, libbox, clash API and oom-killer

- e001d60a5b (Fix external UI ZIP extraction path traversal and root-file panic) -> `experimental/clashapi/server_resources.go`, `experimental/clashapi/server_resources_test.go`
- 402569b6f9 (Fix the global logger retaining stopped service instances) -> `box.go`, `daemon/instance.go`, `daemon/instance_logger_test.go`, `debug_http.go`, `debug_http_test.go`
- 74c1391da7 (Fix remote API client timeouts from gRPC service config lookups) -> `daemon/client.go`, `experimental/libbox/command_client_remote.go`, `experimental/libbox/command_client_remote_test.go`
- 75e0f0d20e (Cancel pending USB requests when a shared device detaches) -> `daemon/started_service_usbip.go`, `daemon/started_service_usbip_test.go`
- d31a43ff31 (Fix OOM killer not resetting again after a reset leaves memory above armed) -> `service/oomkiller/timer.go`, `service/oomkiller/timer_test.go`
- 99f20dda88 (Fix oom-killer JSON cache cleanup) -> `service/oomkiller/badcleanup.go`, `service/oomkiller/badcleanup_jsonv2.go`, `service/oomkiller/badcleanup_jsonv2_test.go`, `service/oomkiller/badcleanup_test.go`
- 33df2f2912 (boxdd: Generate crash reports on Windows service stop timeouts) -> `experimental/boxdd/cmd_run_windows.go`
- 046c46eacb (Fix config check sharing service registry with the running instance) -> `cmd/sidera/cmd_check.go`, `cmd/sidera/cmd_check_registry_test.go`, `cmd/sidera/cmd_run.go`, `cmd/sidera/cmd_tools.go`, `daemon/check_config_test.go`, `daemon/instance.go`
- f9fcb8964f (Fix usage and cache files overwritten when loading fails) -> `service/ccm/service.go`, `service/ccm/usage_load_failure_test.go`, `service/ocm/service.go`, `service/ocm/usage_load_failure_test.go`, `service/ssmapi/cache_load_failure_test.go`, `service/ssmapi/server.go`
- 3439be1bbb (Do not hide groups containing only a single item) -> `daemon/read_groups_test.go`, `daemon/started_service.go`
- b5d5338e52 (Fix memory pressure callback restarting stopped OOM killer timer) -> `service/oomkiller/timer_darwin.go`, `service/oomkiller/service_darwin.go`, `service/oomkiller/timer_darwin_test.go`

### Tools, build, CI and release

- 36a1609f81 (Fix unshare network namespace crash on Linux arm64 and signal exit status) -> `cmd/sidera/cmd_run_userns_linux.go`, `cmd/sidera/cmd_run_userns_linux_test.go`
- 68e3ca7012 (Fix multiplex min_streams ignored without max_connections) -> `common/mux/client.go`, `common/mux/client_test.go`, `docs/configuration/shared/multiplex.md`, `docs/configuration/shared/multiplex.zh.md`
- b3724b5b63 (Fix generate_completions build) -> `Makefile`, `cmd/sidera/generate_completions.go`, `cmd/sidera/main.go`, `script/ci-release-gate.sh`
- 9d103249e2 (release: Fix rpm package format with rpm 6) -> `.github/workflows/build.yml`, `.github/workflows/linux.yml`
- f5f4995c32 (Fix systemd daemon reload after package installation) -> `release/config/sidera.postinst`
- xray d0a99089d1 (DefaultSystemDialer: Avoid Darwin outbound UDP port collision with TUN source port (#7596)) -> `common/dialer/default.go`, `common/dialer/tun_udp.go`, `common/dialer/tun_udp_test.go`
- xray 1b72b90c72 (XHTTP/3, Hysteria, MASQUE clients: Close the packet conn before the QUIC transport (#7459)) -> `cmd/sidera/cmd_tools_fetch_http3.go`, `common/httpclient/http3_transport.go`, `common/httpclient/http3_transport_test.go`, `common/networkquality/http3.go`

### V2Ray transports

- 27c872d81f (Bound httpupgrade and websocket upgrade handshakes by context and timeout) -> `transport/v2rayhttpupgrade/client.go`, `transport/v2rayhttpupgrade/client_test.go`, `transport/v2raywebsocket/client.go`, `transport/v2raywebsocket/client_test.go`
- ce80d4615c (Fix gRPC lite stream reads after empty messages) -> `transport/v2raygrpclite/conn.go`, `transport/v2raygrpclite/conn_test.go`
- 19478a1bfb (Fix early websocket conn declaring lazy headroom) -> `transport/v2raywebsocket/conn.go`, `transport/v2raywebsocket/conn_test.go`, `transport/v2raywebsocket/writer.go`

### libbox stream sessions

- a5eca4d79c (Fix libbox stream sessions deadlocking on close and missing connection loss, Windows legacy settings migration, WireGuard wake packet loss and slow HTTP/3 fallback) -> `experimental/libbox/command_client.go`, `experimental/libbox/command_client_receive_stream_test.go`, `experimental/libbox/command_types.go`, `experimental/libbox/command_types_tailscale_ssh.go`, `experimental/libbox/command_types_usbip.go`


Notes on covered and clustered entries:

- `d553a29433` is the cumulative port that also covers `7a9660846b`,
  `61977994c3` and `f2816c2582` (DNS reverse mapping).
- `92724ee548` also covers Xray `b1dfdf25e7` (uTLS random pool restricted to
  X25519MLKEM768 fingerprints) and `39501357a5` (stop stripping MLKEM from the
  REALITY ClientHello); `utls` stays at v1.8.7.
- `ac752224f6` also covers Xray `167a1b1a00` (ALPN single `http/1.1` ALPS
  trim).
- `a9c21da539` also covers twin `528d8fd3db` (close UDP sockets on device
  address change).
- `ce2448e1a9` also covers twin `5dd9f13d9c` (WireGuard TCP keepalive
  defaults).
- `a97a22a698` also covers twin `8468b5a289` and the earlier upstream states
  `472c4f6f1`, `c02145b36`, `4da1b2ac06` (system VPN interface naming and
  recovery after failed reconfiguration).
- `f82c724b3d` (drop direct-outbound UDP packets to unresolved domains) and
  `be54f9afef` (shared `common/iponly` packet wrapper) are companions to
  `ddf3d10b19` (direct outbound UDP domain unmapping, ported as a follow-up to
  the earlier batch). Only the shared `common/iponly` wrapper from
  `be54f9afef` applies here; the endpoint wrappers in Sidera stay on the
  pre-`be54f9afef` baseline. Direct `ListenPacket` applies the same filter so
  the check still holds when `direct` is selected through a Selector or
  URL-test group.
- Xray `5d8b20239f` (VLESS outbound UDP/443 dropping) is implemented in the
  route connection manager: the VLESS outbound returns
  `adapter.ErrPacketConnectionRejected` and `route/conn.go` drains the inbound
  packet connection before reporting the failure, keeping group interrupt and
  URL-test history accounting paths intact.
- An independent review of the port batch produced follow-up fixes in the same
  branch: DHCP interface-update locking and close cancellation, private D-Bus
  cleanup on systemd-resolved start failure, context-cancellable rejection
  drain, per-connection authenticator snapshots with managed-user hot updates,
  ShadowTLS v1/v2 detour user propagation, IPv6 zone preservation for
  non-dialer STUN servers, direct `iponly` filtering through groups (Selector /
  URL-test interrupt wrapping), ccm/ocm usage-load gating, WebSocket
  handshake timeout handling, and test hardening.

Evaluated but deliberately not ported in this batch:

- `060f54a9a5`, `8dbc70becf`, `f4e75a44e1`, `03e92d2491`, `9d717695c8` (naive
  outbound crash, stall and preamble fixes): need the cronet-go pin
  `e6cf7d3dc950` (Chromium 154, purego 0.11.3), which is not available in the
  current build environment; defer with the pin bump.
- `b03f8b149f` (OpenVPN TLS cipher and group compatibility): requires
  `sing-openvpn` v0.1.1-0.20261110110144-d960c91f9c4e.
- `961b56b176`, `9d3a1825d5`, `0cdfc45e26` (ECH config from DNS for TLS/QUIC
  and ECH cache sharing): cross-cutting `common/tls` + `httpclient` + `dns` +
  quic feature backport; keep for a dedicated ECH round.
- `6a12d5af23`, `c9bad11f35` (EDNS0 TCP keepalive and dead reused DNS
  connections): redesign of multiplexed DNS connection keepalive; the earlier
  timer fix is superseded by it.
- `4913f787fb` (endpoint lifecycle ordering and device reconfiguration):
  11-file cross-package change; the endpoint ports in this batch use the
  `a97a22a698` final form without it.
- `e13e6ce67b` (reserve FakeIP addresses before allocation): rewrites the
  fakeip store and adapter API (`0964977b76` applied standalone instead).
- `66502b6206`, `2467fc780b`, `6e6b3e977f` (Darwin dnsinfo / mDNSResponder /
  older Apple local DNS): Apple-only code paths that cannot be tested in this
  environment.
- `8c4d17b8cd` (bound concurrent Linux process scans): rewrites the Linux
  process-search model across 13 files; independent process-search fixes
  (`4ef3432c0d`, `0265f31f84`, `36112cd886`, `895293e572`, `f5e92e18b2`) are
  applied on the current model.
- `d7cacb32db` (HTTP/2 and HTTP/3 proxy client connection handling): 18-file
  rework; defer to a transport-focused round.
- `581e45ebca` (shared file watcher for local rule-sets and certificate watch
  paths): lower-priority refactor.
- `cb61eae754`, `f79b35a122` (route-options `fallback_delay` format and
  unknown-field rejection): configuration schema change, deferred together.
- `50b2711970` (JSON schema IP validation), `c57f1765e4` (daemon stream
  subscription state rework), `d6d748fe39` (expose static USB/IP servers in
  device status): new API/schema surfaces deferred to a separate UI/daemon
  round.

## Porting Rules

1. Record the upstream file, revision, and Sidera destination for every direct port.
2. Preserve upstream copyright and SPDX/license notices.
3. Prefer published protocol specifications and independent tests over copying code.
4. Do not import or start a complete second proxy core.
5. Reject unsupported configuration explicitly instead of silently changing behavior.
