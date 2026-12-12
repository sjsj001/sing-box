!!! quote "sing-box 1.13.0 中的更改"

    :material-plus: [quic_congestion_control](#quic_congestion_control)

### 结构

```json
{
"type": "naive",
"tag": "naive-in",
"network": "udp",

... // 监听字段

"users": [
{
"username": "sekai",
"password": "password"
}
],
"quic_congestion_control": "",
"send_queue_target": "",
"chain": {},
"tls": {}
}
```

### 监听字段

参阅 [监听字段](/zh/configuration/shared/listen/)。

### 字段

#### network

监听的网络协议，`tcp` `udp` 之一。

默认所有。

#### users

==必填==

Naive 用户。

#### quic_congestion_control

!!! question "Since sing-box 1.13.0"

QUIC 拥塞控制算法。

| 算法             | 描述                 |
|----------------|--------------------|
| `bbr`          | BBR                |
| `cubic`        | CUBIC              |
| `reno`         | New Reno           |

默认使用 `bbr`。

#### send_queue_target

TCP 连接的大块写入最多可以给到客户端的路径增加多少排队延迟，格式为时长。不设时关闭；建议值 `40ms`。

一个 HTTP/2 会话承载客户端的所有流，它的流量控制窗口（naive 客户端每个会话 128MB）让一个大下载就能填满瓶颈队列，挡在其他所有流前面。设置后，4KiB 及以上的写入在以下条件同时成立时等待：连接的平滑 RTT 比路径的最小 RTT 高出超过此值（路径的最小 RTT 是到同一客户端地址的连接在最近 10 秒内报告的最小值），并且它自己未确认和未发送的字节会超过 交付速率 ×（这个最小 RTT + 此值）。更小的写入（例如 CONNECT 的应答）总是立即发出。

设为 40ms 时，经两跳链、8 个并行下载、同一路径上每 0.5 秒一个小请求：10Mbps 下小请求中位 175ms、最长 0.51 秒（关闭时 10.8 秒和 14.7 秒），吞吐 9Mbps（关闭时 10Mbps）；50Mbps 下中位 128–145ms、最长 0.37–1.2 秒（关闭时 0.7 秒和 8.8 秒），吞吐 47Mbps（关闭时 48Mbps）。不限速时 8 个流 1764Mbps（关闭时 1888Mbps），单个流 485Mbps 不变。

已知两种失败情况：

- 瓶颈与不经过它的基于丢包的流量（例如其他主机的 CUBIC 下载）共用时，它会让路：一个下载曾被压到约 2Mbps，而 iperf 拿到 45Mbps。现象是下载慢，但小请求不卡。
- 到客户端的路由变长后，最长约 5 分钟内（直到内核放掉旧的最小值），变长的往返被当作排队：从 35ms 变为 135ms 后，下载被压在 28Mbps（关闭时 47Mbps）。

只在中继到客户端的瓶颈只承载它自己流量的路径上设置。

仅在 Linux 上、仅对使用标准 TLS 配置的 TCP 生效：reality、kTLS、不带 TLS 和 QUIC 都不生效。

#### chain

允许客户端指定本入站之后的代理。默认开启，允许任意主机；本对象只用来收窄或调整。

```json
{
  "allowed_hosts": ["b.example.com", ".relay.example.org"],
  "max_hops": 4,
  "max_clients": 16,
  "idle_timeout": "5m",
  "certificate": [],
  "certificate_path": ""
}
```

设置了 [`chain`](/zh/configuration/outbound/naive/#chain) 的客户端在每个 CONNECT 里带上链的其余部分。本入站以 naive 客户端拨号其中第一跳，把剩下的转交给它，并把连接送过去。收不到链的最后一个代理拨号目标。每段链路各有自己的 TLS 会话：不会重复加密，而沿途每个代理都能读到其后各跳的凭据。

下一跳要经过本节点的路由规则，等同于同一用户对其地址发起的普通 CONNECT（`https` 按 TCP，`quic` 按 UDP）：规则拒绝它，则拒绝整条链；否则通过规则选出的出站拨号下一跳（未设置任何选项的 direct 出站即普通拨号）。链末端的目标只由最后一个代理匹配。链式连接不出现在本节点的 Clash API 中。本入站不能承载的链（规则拒绝下一跳、下一跳不在允许列表、超过 `max_hops`、无法解析、构建不含 naive 出站）一律回 503，绝不在本节点出站。

每个（下一跳，链的其余部分，规则选出的出站）使用一个 naive 客户端，各自有自适应连接池；空闲超过 `idle_timeout`（默认 `5m`）即关闭，最多保留 `max_clients` 个（默认 16）。链最长 `max_hops` 跳（默认 4）。

`allowed_hosts` 设置时，下一跳只能是这些主机，精确匹配；以点开头时匹配该后缀下的任意名称。为空时允许规则允许的任意主机。下一跳的证书必须能被系统根证书验证；设置了 `certificate` / `certificate_path`（PEM 根证书）时改为只用这些根证书验证：设置后，除非包含其根证书，使用公共证书的下一跳将不再被信任。每个下一跳都必须运行此版本：旧版本会忽略链并自己成为出口。

对发送 smart 版本 2 的客户端，smart 心跳由链的最后一跳应答，无论链是配置的还是客户端指定的。配置的下一跳若是不应答心跳的服务端（原版 naiveproxy 或 Caddy，会对心跳回 502），由它之前的最后一个中继代为应答。

#### tls

TLS 配置, 参阅 [TLS](/zh/configuration/shared/tls/#入站)。

使用标准 TLS 配置时，`handshake_timeout` 对 TCP 监听不起作用：握手在 HTTP 服务器第一次读取时进行，改由 30 秒的请求头超时限制。不经 `crypto/tls` 提供的配置（例如 reality）仍使用这个设置。