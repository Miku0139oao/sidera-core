### 结构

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

  ... // 拨号字段
}
```

### 字段

#### server

==必填==

服务器地址。

#### server_port

==必填==

服务器端口。

#### password

==必填==

共享密码。

#### paths

会话使用的 UDP 路径（套接字）数量，范围 1 到 16。

默认使用 `1`。

#### mtu

放到网络上的最大 UDP 载荷，范围 1200 到 65507。

默认使用 `1452`。

#### fec

为流数据包添加前向纠错修复包。

默认禁用。

#### obfs

使用 Tsubasa 混淆层包装数据包。Tsubasa 312.25 或更新的服务器会按客户端使用的方式回应，无需匹配配置。

默认禁用。

#### obfs_prefix

混淆层前缀。

可选值：`none`、`tls`

默认使用 `none`。

`tls` 需要启用 `obfs`。服务器接受任一前缀。

#### network

启用的网络协议。

`tcp` 或 `udp`。

默认所有。

### 服务器

需要启用流的 Tsubasa v2（310 代或更新）服务器，例如 `tsubasa-tun -streams`。TCP 连接作为可靠流打开；UDP 数据报通过流向 `udp:` 目的地址发送，需要服务器声明数据报支持。每个 UDP 数据报必须能容纳在单个隧道数据包中（大约为 `mtu` 减去隧道、流与 64 字节数据报开销），除非由 FEC 修复，否则不会重传；路径承载更大的 UDP 载荷时应调高 `mtu`。

### 拨号字段

参阅 [拨号字段](/zh/configuration/shared/dial/).
