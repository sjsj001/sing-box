---
icon: material/new-box
---

!!! question "Since sing-box 1.13.0"

### Structure

```json
{
  "type": "naive",
  "tag": "naive-out",

  "server": "127.0.0.1",
  "server_port": 443,
  "username": "sekai",
  "password": "password",
  "insecure_concurrency": 0,
  "extra_headers": {},
  "stream_receive_window": "",
  "udp_over_tcp": false | {},
  "quic": false,
  "quic_congestion_control": "",
  "quic_session_receive_window": "",
  "chain": [],
  "tls": {},

  ... // Dial Fields
}
```

!!! warning "Platform Support"

    NaiveProxy outbound is only available on Apple platforms, Android, Windows and certain Linux builds.

    **Official Release Build Variants:**

    | Build Variant | Platforms | Description |
    |---------------|-----------|-------------|
    | (no suffix) | Linux amd64/arm64 | purego build, `libcronet.so` included |
    | `-glibc` | Linux 386/amd64/arm/arm64/mipsle/mips64le/riscv64/loong64 | CGO build, dynamically linked with glibc, requires glibc >= 2.31 (loong64: >= 2.36) |
    | `-musl` | Linux 386/amd64/arm/arm64/mipsle/riscv64/loong64 | CGO build, statically linked with musl |
    | (no suffix) | Windows amd64/arm64 | purego build, `libcronet.dll` included |

    For Linux, choose the glibc or musl variant based on your distribution's libc type.

    **Runtime Requirements:**

    - **Linux purego**: `libcronet.so` must be in the same directory as the sing-box binary or in system library path
    - **Windows**: `libcronet.dll` must be in the same directory as `sing-box.exe` or in a directory listed in `PATH`

    For self-built binaries, see [Build from source](/installation/build-from-source/#with_naive_outbound).

### Fields

#### server

==Required==

The server address.

#### server_port

==Required==

The server port.

#### username

Authentication username.

#### password

Authentication password.

#### insecure_concurrency

Number of concurrent tunnel connections.

When omitted (or `0`) the pool is adaptive: an idle client holds at most one connection; concurrent traffic rides at least two, so a single bad pipe cannot stall everything; parallel streams toward one destination — a segmented download — spread two per connection, since packing them caps the aggregate at a single TCP flow's ceiling; and below the ceiling no connection carries more than four streams. A bulk transfer hogging a pipe gets routed around, and a recently-drained connection is reused before a new one is dialed. The ceiling is a quarter of total memory (the cgroup limit or the machine total on Linux; a 2GB host is assumed on other platforms, 64MB on iOS) divided by the session receive window, clamped between 2 and 16: the default `128mb` window allows four connections on a 2GB host elsewhere, three on Linux, where such a host reports a little under 2GB. At the ceiling new streams stack onto the existing connections, which then carry more than four streams each. With `quic` enabled and this field omitted there is no pooling — always a single connection.

An explicit value keeps exactly that many pools, with new streams balanced onto the least busy one — still skipping a pool a bulk transfer sits on, and still capping parallel streams to one destination at two per pool. With `quic` enabled an explicit value starts that many QUIC engines, one connection each (on iOS a single engine).

Multiple connections make the tunneling easier to detect through traffic analysis, which defeats the purpose of NaiveProxy's design to resist traffic analysis.

#### extra_headers

Extra headers to send in HTTP requests.

#### stream_receive_window

HTTP/2 receive window, as a number in bytes or a string like `"20mb"`.

!!! warning "Session window, not stream window"

    Despite the name, this value is the **session** (connection-level) receive
    window. Cronet advertises **half of it** as the per-stream window. A value
    of `20mb` therefore caps a single stream at 10MB in flight — size legs so
    that half the value still covers `bandwidth × RTT`, or single-stream
    throughput is capped below line rate.

`128mb` is used by default (NaiveProxy's default; 64MB per stream — Chromium's own default is 15MB per session and 6MB per stream), `4mb` on iOS. When `quic` is enabled the halving rule does not apply: the value is the per-stream window directly — see `quic_session_receive_window`.

When this field is empty, stream windows are auto-tuned where the client's
socket reports its RTT (Linux and Android). A session starts each stream at
what 1200Mbps needs over the path's RTT, 8MB at least, which is what carries
a stream at full speed from the start. Beyond that a stream doubles its
window, up to 64MB, only when it keeps consuming half of it within two round
trips while the path's smoothed RTT is at most 1.5 times its minimum. A slow
reader therefore holds the starting window rather than 64MB, and a queue on
the path does not grow the window it would fill. Setting the field turns
auto-tuning off: half the value is then the fixed per-stream window. With a
`detour` the default window is used fixed, since the RTT seen there is only
that of the hop to the detour.

#### udp_over_tcp

UDP over TCP protocol settings.

See [UDP Over TCP](/configuration/shared/udp-over-tcp/) for details.

#### quic

Use QUIC instead of HTTP/2.

#### quic_congestion_control

QUIC congestion control algorithm.

| Algorithm | Description |
|-----------|-------------|
| `bbr` | BBR |
| `bbr2` | BBRv2 |
| `cubic` | CUBIC |
| `reno` | New Reno |

`cubic` is used by default (the default of Chromium, which NaiveProxy is based on).

#### quic_session_receive_window

QUIC session (connection-level) receive window, as a number in bytes or a string like `"15mb"`.

Unlike `stream_receive_window`, the halving rule does not apply here: when `quic` is enabled, `stream_receive_window` is the per-stream window directly (default 6MB) and this field is the session window (default 15MB).

Only takes effect when `quic` is enabled.

#### chain

Proxies to go through after this one, nearest first: `https://user:pass@host:port` for HTTP/2, `quic://user:pass@host:port` for HTTP/3. The port defaults to 443; nothing else may be given.

Sent with each CONNECT to the server, whose naive inbound carries chains by default (see [`chain`](/configuration/inbound/naive/#chain)) unless it does not allow the first hop; each hop dials the next and the last one dials the destination. The credentials of every hop are sent to the hops before it.

#### tls

==Required==

TLS configuration, see [TLS](/configuration/shared/tls/#outbound).

Only `server_name`, `certificate`, `certificate_path` and `ech` are supported.

Self-signed certificates change traffic behavior significantly, which defeats the purpose of NaiveProxy's design to resist traffic analysis, and should not be used in production.

### Dial Fields

See [Dial Fields](/configuration/shared/dial/) for details.

The TCP connection to the server is dialed by sing-box on a cronet thread pool thread, so the other streams of the engine go on while it is in progress, and dials started in a burst run side by side. A blackholed server costs the new session the whole connect timeout (5s by default) and nothing else; `connect_timeout` only sets how long that session waits. A dial still running after about 250ms gets a second one started next to it, as Chromium does for its own sockets, and the first to connect is used. UDP sockets for QUIC are still dialed on cronet's network thread: a dial that has to handshake, through a detour, stalls the engine for as long.
