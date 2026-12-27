# we-local 设计文档

> 好友间 P2P 网络传输层：WebRTC 直连 + salt-linker WS 中继 + KCP 无缝切换。
> 本文档随实现逐步完善；阶段 1 只覆盖传输核心。

## 1. 分层

```
载体 Carrier（帧级）
  ├─ WS binary（中继）：每条记录先过 Noise 密封（AEAD）
  └─ WebRTC DataChannel（直连）：不密封，DTLS 已在最底层
        │  1 个 WS 帧 / 1 条 DC 消息 = 1 个 KCP 包
KCP（消息模式，MTU 1200）          ← 可靠、有序；切换时状态不重建
  │
smux                              ← 多路复用
  ├─ control stream                ← SDP/ICE、keepalive、断开原因
  └─ data streams                  ← 每个上层请求 / 升级连接一条
```

- Noise 只属于中继载体：WS 是可靠有序流，nonce 单调成立；DC 不可靠无序，不在其上跑 Noise，
  可靠性交给 KCP、机密性与身份交给 DTLS。
- KCP 状态在两个载体间共享，切换不丢字节。

## 2. Carrier 抽象

```go
type Carrier interface {
    ReadFrame(ctx context.Context) ([]byte, error)
    WriteFrame(ctx context.Context, frame []byte) error
    Close() error
}
```

- 帧按写入顺序交付（测试用的内存载体保证这一点；DC 载体有序性由 KCP 恢复）。
- `FrameCarrier`：能区分 text/binary 帧（WS 中继需要，text 帧承载密封后的控制记录）。
- `TextFrameCarrier`：能写 text 帧。
- 实现：内存（单测）、WS（`github.com/shynome/websocket`，阶段 2/4；coder/websocket fork，浏览器 wasm 可用）、DataChannel（pion/webrtc，原生与 js/wasm 共用，阶段 2）。

## 3. Noise 握手与 PSK（仅 WS 中继）

- 密码套件：Noise IKpsk2，X25519 + ChaChaPoly + BLAKE2s（`github.com/flynn/noise`）。
- 1-RTT：initiator 的静态公钥随 msg1 的 `s` token 传输，两条消息完成握手；
  PSK 在 msg2 的 psk token 混入（placement 2）。

```
node2(访问方)                            node1(被访问方)
  msg1 = version(2) | key_tag(8) | Noise msg1
  ─────────────────────────────────────────▶
   key_tag = SHA256(responder_pubkey)[:8]，用于 node1 选择关系密钥
   msg1 payload:  {pk, code, protocol}
                                          校验公钥 / PSK 或配对码
  ◀─────────────────────────────────────────
  msg2 payload:  {transport_mode, protocol}
```

- `transport_mode` 是能力位掩码（`1=relay`、`2=direct`、`3=relay|direct`）；`0` 表示两种传输都不支持，接收方直接拒绝并断开连接，双方均输出警告日志（不回退中继）。

- 认证方式（按优先级）：
  - **PSK**：双方持有同一把 32 字节关系密钥（`DialConfig.PSK` / `AcceptConfig.PSK` 或
    `AcceptTarget.Verify` 返回），握手用 IKpsk2 完成双向认证，不再校验配对码；
  - **首次配对**：无 PSK 时使用全零 32 字节占位 PSK，安全性来自 IK 静态密钥 +
    配对码（`PairingCode`）。
- 首次配对完成后由设备侧通过控制消息下发随机 PSK（`Session.SendPSK` / `RecvPSK`：
  `{"type":"psk","payload":{"psk":"<base64>"}}`，好友持久化成功后回 `psk_ack`），
  双方持久化后下次连接使用 `DialConfig.PSK` / `AcceptConfig.PSK`。不再使用
  relationship ID 作为握手凭据。
- 握手完成后由 `ChannelBinding`（握手哈希）经 HKDF 派生：
  - 两条方向密钥（initiator→responder / responder→initiator），用于 record 加密；
  - `conv`（KCP 会话 id，4 字节，双方各自计算，不额外传）；
  - 会话 ID（`Session.ID()`，双方各自计算，仅作标识、不作凭据）。
- 校验失败直接关连接、不回 msg2（避免成为探测 oracle）。

## 4. record 格式（仅 WS 中继）

```
version(1) | kind(1) | nonce(8, BE) | AEAD(ciphertext)
```

- 1 个 ws binary 帧 = 1 条 record，不需要长度前缀。
- `kind`：`1=control`、`2=data`，两套 nonce 计数独立；接收端要求 nonce 严格递增（防重放）。
- data record = 一个 KCP 包；control record（切换前）封装为 ws text 帧：

```json
{ "v": 1, "d": "<base64(record)>" }
```

  明文不出现 SDP / ICE / 配对码；linker 只能看帧长和时序。

## 5. KCP

- 消息模式：1 个 WS binary 帧 / 1 条 DC 消息 = 1 个 KCP 包，MTU ≤ 1200（给 DC 留余量）。
- 参数：窗口 128/128、`NoDelay(0, 40, 0, 0)`、update 间隔 10ms。
- 不直接用 kcp-go 的高层 `Session`/`NewConn`，而是用 `kcp.NewKCP(conv, output)` 直控，
  `output` 回调把待发包送入写循环，从而能按载体切换写出路径。
- `kcpConn` 把 KCP 的完整消息队列适配成 `net.Conn` 供 smux 使用；单条消息上限 32KiB，
  避免 smux 大帧撑爆接收窗口。

## 6. 无缝切换（UseDirect）

「无损切换」靠三件事：一条 KCP 会话、两个载体同时可读、KCP `sn` 去重。

1. 双方经（Noise 密封的）信令通道交换 SDP/ICE，各自建 `RTCPeerConnection`。
   SDP 里的 DTLS fingerprint 是直连唯一的身份依据：linker 改不了密封内容，改了就对不上证书。
2. DataChannel `OnOpen` 后立即成为首选写出载体；`UseDirect` 设置 preferDirect、`ResetRTO`，
   并启动 direct 读循环。
3. 写方向：优先 direct，写失败即回落 relay（relay 一直保持可读）。
   读方向：两个载体同时喂同一个 KCP `Input`（relay 帧先解封），重复包由 KCP `sn` 丢弃。
4. 收到对端在 DC 上的第一个 KCP 包 = 对端也已完成切换，这是关闭 ws 的前置条件；
   再读一个 drain 窗口（≈2×srtt，上限 1s）收完在途段，然后 `Close(1000)`。
5. 切换不需要额外消息；直连断开时自动回落 relay。

## 7. smux

- 每条会话一条 smux session（协议版本 1；关闭 smux 自带 NOP keepalive，改由 tunnel 控制流 ping/pong）；会话建立后立即开一条 control stream（keepalive、断开原因、切换后控制）。
- data stream 按需打开，对应每个上层请求 / 升级连接；smux stream 支持 `CloseWrite()` 半关闭，`trackedStream` 与 `sdk.remoteAddrConn` 会透传该能力。
- keepalive 与空闲回收：`SessionConfig` 可配 `KeepAliveInterval`（默认 30s）、`KeepAliveTimeout`（默认 10s，等待 keepalive ping 响应 / 写超时）、`IdleTimeout`（默认 5m；负值禁用）。tunnel 层在 control stream 上发送内部 `_keepalive_ping` / `_keepalive_ack` 消息，双方独立配置 keepalive 也能正常互探；idle 只按应用流读写/打开/半关闭活动计，keepalive 不刷新 idle；到期以 `ErrIdleTimeout` 关闭。
- 关闭顺序：先标记 closing，给 control stream 设过期 deadline 并等待 control 读循环退出，再给所有活跃 stream 设过期 deadline，最后关闭 smux session。
- 注意：`relay/device.go` 与 salt-linker 之间的设备 link 协议仍使用 yamux（salt-linker 侧固定），不属于隧道内 smux 多路复用。

## 8. salt-linker 接入

- 设备侧（`relay.ServeDevice`）：
  - `websocket.Dial(linkURL, Subprotocols: ["wshttp", "link"])`；
  - `websocket.NetConn(ctx, conn, MessageBinary)` → `yamux.Server` → `http.Serve`；
  - `/api/salt/whip/` 上 `websocket.Accept(Subprotocols: ["welocal-v1"])`，包装为 `WSCarrier` 交给上层回调；
  - 断线按指数退避重连（1s → 30s）。
- 好友侧（`relay.DialWhip`）：`websocket.Dial(whipURL, Subprotocols: ["welocal-v1"])`，非 101 响应映射为 `StatusError`。
- 数据面：tunnel 握手 / record / KCP 跑在 whip WS 之上；数据走 ws binary 帧，控制信令密封后走 ws text 帧（`{"v":1,"d":"<base64(record)>"}`）。
- 控制消息发送在 `Session` 内用 `controlSendMu` 串行化，保证并发发送时 record nonce 写入顺序严格递增。
- 控制消息接收用无界队列（`enqueueControl` / `RecvControl`），读循环不阻塞，避免大量信令帧阻塞同一条 WS 上的 KCP binary 帧。
- 多 linker：`DeviceConfig.LinkURLs`（兼容 `LinkURL`）为每个 URL 起独立重连循环；好友侧 `DialFailover` 按优先级依次 `DialWhip` + Noise 握手，任一拨号/状态错误/握手失败切下一个。
- SSH linker（原生构建）：`ssh://user:pass@sshd.host:22/80/127.0.0.1` 拨号 sshd 后通过 `ssh.Client.Listen("tcp", rhost:rport)` 建立反向端口转发（路径段依次为远端端口与远端监听地址，默认 `80` / `127.0.0.1`），在转发 listener 上直接 `http.Serve` whip handler；浏览器/Node 的 wasm SDK 不支持 SSH，配置解析时忽略 `ssh://` 并 `console.warn`。
- 设备退出：`serveDeviceOnce` 用 `http.Server.ConnState` 记录 link yamux 流（含被 whip hijack 的流），ctx 取消时先给所有流设过期 deadline，再关闭 server / yamux session / WS；否则 wasm 协作调度下 `yamux.Stream.Read` 会在 `shutdownCh` 关闭后自旋冻结页面。

## 9. WebRTC 直连

- `relay.ConnectDirect`（pion/webrtc/v4，原生与 js/wasm 共用）使用统一信令 JSON：
  - 控制消息类型 `direct`；payload 为 `{"type":"offer|answer|candidate","attempt":...,"sdp":...,"candidate":...}`；
  - `attempt` 隔离后台重试的过期 offer/answer/candidate（空值兼容旧/browser 端）；
  - candidate 为 `RTCICECandidate.toJSON()` 对象（`candidate` / `sdpMid` / `sdpMLineIndex` / `usernameFragment`）。
- DataChannel label `we-local`，`ordered=false`、`maxRetransmits=0`（可靠性交给 KCP）；DC open 后 `UseDirect`，`WaitDirectFirst` 确认对端也在 DC 上发出 KCP 包后 drain 500ms 再 `CloseRelay`。
- 远程 candidate 在 remoteDescription 设置前先缓存，设置后回放。
- 浏览器端直接连接本地模拟 salt-linker 时，Chromium 需禁用 mDNS host candidate 混淆（`--disable-features=WebRtcHideLocalIpsWithMdns`）。

## 10. wasm / 浏览器

- 纯 Go 核心（`carrier/`、`tunnel/`）不 import 网络 / 文件系统，保证 `GOOS=js GOARCH=wasm` 可编译。
- WS 载体在 wasm 下由 `github.com/shynome/websocket` 的 js 实现桥接浏览器原生 WebSocket；WebRTC 直连复用 `relay/` 的 pion/webrtc/v4 路径（其自带 js/wasm 实现），策略、后台重试、自动重连复用 `relay.RunDirect` / `relay.Manager`，tunnel / smux / KCP / Noise 复用同一套 Go 代码。
- `browser/cmd/e2e` 是 e2e 用 wasm 入口：从 URL query 读配置，先经配对码完成首次配对并接收设备下发的 PSK（`RecvPSK`），再用 PSK 新建 `relay.Manager` 执行「WS 中继连接 → 直连自动升级 → 中继关闭 → 断线重连（仍用 PSK）并重新升级直连 → 回显校验」，结果写入 `window.__welocalResult`。
- `browser/e2e_test.go` 编译 wasm、启动本地模拟 salt-linker + Go 设备节点（首配时下发 PSK，之后用 PSK 接受连接），用 Playwright（`browser/e2e/run.mjs`）在 Chromium 中跑页面并校验结果。

## 11. 目录

```
carrier/   carrier.go, memory.go, ws.go, datachannel.go
tunnel/    handshake.go, record.go, kcp.go, mux.go, control.go, session.go, psk.go
relay/     device.go, whip.go, direct.go, direct_native.go, direct_js.go, manager.go
gateway/   hostname.go, client.go, host.go
sdk/       config.go, node.go, device.go（可复用节点 + Config interface）, cmd/welocal-wasm/（wasm 入口）, js/index.js（ESM 封装）
browser/   cmd/e2e/, sdk_e2e_test.go, sdk_node_e2e_test.go, e2e/, e2e_test.go
```

## 12. 参数与安全

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| KCP MTU | 1200 | 兼容 DC，避免分片 |
| KCP 窗口 | 128/128 | — |
| WS 单帧读上限 | 64 KiB | SDP 可能几 KB，必须显式放开 |
| 首包时限 | 5s | 超时即关；未认证连接不做 DH |
| 握手 TTL | 10s | — |
| 单条 KCP 消息上限 | 32 KiB | 见 §5 |
| 关系 PSK | 32 字节 | Noise 规范要求；`tunnel.GeneratePSK()` 随机生成，首次配对后下发 |

## 13. 威胁模型（要点）

- 中继与旁观者只能看密文；无法读取或篡改 record（AEAD）。
- record nonce 严格递增，防重放/乱序注入。
- 直连只依赖 DTLS + 信令里固定的 fingerprint，不叠加 Noise（避免双重加密）。
- 未认证连接（key_tag 查不到）立即关闭，不做 DH。
- 关系 PSK 只通过已认证的 Noise 控制通道下发；后续握手用 IKpsk2 认证，PSK 错误直接握手失败；
  设备侧仍校验发起方静态公钥与好友记录匹配。

## 14. 直连策略、故障转移与恢复（阶段 3）

- `relay.RunDirect(ctx, sess, offerer, DirectConfig)`：
  - `relay_only`：不发起直连，只等会话/ctx 结束；
  - `direct_only`：尝试一次，失败关闭会话；成功后直连丢失时中继仍开则以 `ErrDirectLost` 关闭，否则随中继已关的会话一起结束；
  - `auto`（默认）：直连失败/丢失且中继仍开时按指数退避（默认 1s → 30s）后台重试，直到成功或会话结束。
- `relay.Manager`：持有 `WhipURLs`、`Dial`、`Direct`、`Offerer`、重连退避；`Run(ctx)` 用 `DialFailover` 建链、按策略运行 `RunDirect`、会话结束后自动重建；`Session(ctx)` 等待并返回当前存活会话（重连后是新 session，旧流需上层重试）；`Close()` 停止并关闭当前会话。原生与浏览器 wasm 入口共用。
- 真实 salt-linker 集成测试（`relay/saltlinker_test.go`）：临时 `--dir` 启动 `../salt-linker/salt-linker`，`superuser create` 后用 PocketBase API 创建 user/device/endpoint 获取 link/whip URL；可用 `SALT_LINKER_BIN` 覆盖二进制路径。

## 15. HTTP 服务访问 SDK（阶段 4）

### 逻辑主机与路由

- 访问地址：`http://<service>.<friend>.<domain>[...]` 或 `http://<friend>.<domain>[...]`（隐式主页 service `@`），默认 `domain = we.localhost`；HTTP 封装（如 `gateway.Node`）可配置自定义 domain（空串用默认）。`sdk.Config` 不再包含 `Domain()`。
- 主机名解析：去掉端口/末尾点并转小写，要求总标签数 = domain 标签数 + 1 或 + 2；`+2` 时 `<service>` 为最左标签、`<friend>` 为次左标签，`+1` 时 service 固定为 `@`、唯一前缀标签为 `<friend>`，其余必须匹配 domain。显式 `home.<friend>.<domain>` 是普通服务名 `home`。
- 每个 HTTP 请求对应一条 smux stream；stream 上跑标准 HTTP/1.1（`http.Transport` 自定义 `DialContext` + `DisableKeepAlives`），所以 SSE/流式下载、POST body、响应头天然支持。

### HTTP 封装（`gateway`）

`gateway` 包是仓库内的 HTTP-over-tunnel 封装，当前仅供 JS SDK 的 `node.fetch` / `device.services` 使用；原生上层（`we`）直接基于 `sdk.Node.OpenStream` / `Listen` 自建 HTTP 客户端和 `net/http.Server`，不依赖本包。`gateway.Node` 的 `OpenStream` 字段可直接接 `sdk.Node.OpenStream`。

```go
node, _ := gateway.NewNode(gateway.NodeConfig{
    OpenStream: sdkNode.OpenStream, // 或 Friends: map[string]SessionSource{...}
    Services:   map[string]http.Handler{"grafana": handler},
    Upstreams:  map[string]string{"files": "127.0.0.1:9000"},
})
go node.ServeListener(ctx, sdkNode.Listen())
resp, _ := node.Do(req) // req.URL = http://grafana.alice.we.localhost/...
```

- `Node` 统一双向能力：
  - `OpenStream`（推荐，接 `sdk.Node.OpenStream`）或 `Friends`（`SessionSource`）打开出站 stream。
  - `Do(req)` / `Fetch(ctx, url)`：返回 `*http.Response`（流式 body）；`ProxyHandler()` 可作为本地 HTTP 网关挂到 `http.Server`。
  - `ServeSession(ctx, sess)`：按 `<service>` 查表分发 `http.Handler` / 上游反代；从会话 `AcceptStream` 作为 `net.Listener` 交给 `http.Server`。
  - `ServeSessionRemote(ctx, sess, remoteIP)`：同上，但包装 accepted conn 的 `RemoteAddr()` 为 `<remoteIP>:0`，用于让入站 HTTP handler 看到配置的 peer IP（仅应用层，不改变真实 TCP 来源）。
  - `SetServicesFunc(fn)`：设置入站 service 实时提供器，每个请求重新读取；传 nil 回退到 `NodeConfig.Services`。
  - `SetFriendsFunc(fn)`：设置出站 `SessionSource` 实时提供器，每次请求/拨号重新读取；传 nil 回退到 `NodeConfig.Friends`。
  - `Close()`：释放 transport。
  - `NewUpstream(target)`：生成反向代理 handler。
- 内部 `client` / `host` 不单独导出；一个配置里 `Friends` 和 `Services`/`Upstreams` 可同时存在；`NodeConfig` 允许为空，后续可通过 `SetFriendsFunc` / `SetServicesFunc` 动态提供。
- 错误：`ErrInvalidHost` / `ErrUnknownFriend` / `ErrUnknownService`；本地 `ProxyHandler()` 对应 404/502/504；未知 service 404，上游不可达 502。

### JS SDK（`sdk/cmd/welocal-wasm` + `sdk/js/index.js`）

- 构建：`GOOS=js GOARCH=wasm go build -o sdk/js/welocal.wasm ./sdk/cmd/welocal-wasm`，并将 Go 自带 `wasm_exec.js` 放到同目录。
- 初始化：`sdk/js/index.js` 为每次 `create(config)` 启动独立 wasm 实例（`WebAssembly.Module` 缓存复用）：`wasm_exec.js` 动态 import 一次、Node 自动补齐 `fs`/`path` 等全局；`config` 通过 `__welocalInit` 传给 Go，Go `main` 启动即解析配置并 resolve `init.result` Promise 返回 `node`；`node.close()` 清理后结束该 wasm 实例。`create(config, wasmUrl?, wasmExecUrl?)` 支持覆盖地址。
- Go 端按文件拆分：`config_js.go`（配置解析并实现 `sdk.Config`）、`fetch_js.go`（节点/HTTP 桥接）、`host_js.go`（device 服务/上游转发）、`bridge_js.go`（Promise/错误转换）、`main_js.go`（启动与生命周期）。
- 可复用 Go 包 `sdk`（非 js 构建，可供 PocketBase 等原生侧实现配置）：定义 `Config` 接口（`Profiles`/`DefaultProfile`/`Peers`/`Device`）、`Profile`/`PeerConfig`/`DeviceConfig`/`DeviceOptions` 与 `Node`（`NewNode`/`OpenStream`/`Listen`/`Close`）。`NewNode` 只读取一次初始 `Config`，之后外部命令式操作：`AddPeer` / `UpdatePeer` / `RemovePeer`（删除时关闭出站 Manager/会话、按握手匹配关系关闭该 peer 的入站会话）、`SetProfiles`、`SetDeviceOptions`、`AddLinkURL` / `RemoveLinkURL` / `SetLinkURLs`；没有周期 reconcile 或轮询。peer 通过 `Profile` 引用命名 `Profile`（`Direct`，握手宣告的 `TransportMode` 由 `Direct.Policy` 推导：`relay_only` → relay、`direct_only` → direct、`auto` → relay+direct），出站 Manager 与入站 `RunDirect` 都按该 peer 生效的 profile 执行。允许空配置启动；`sdk.Node` 不内置 services/HTTP，入站裸流通过 `Listen()` 返回的 `net.Listener` 交给上层，出站通过 `OpenStream(ctx, peer)` 由上层按需读取当前 Manager 表；`sdk.Node` 不内置 `Do`/`Fetch`。JS 侧 `config_js.go` 解析 `create(config)` 后实现同一接口，由 wasm 侧（`gateway`）在其上实现 `node.fetch` / `device.services`，节点组装逻辑不再放在 wasm `package main`。
- 常驻：main 启动 keepalive goroutine（`time.Sleep(time.Hour)`）避免 wasm 单线程 deadlock 检查，同时不阻塞 JS 事件循环；`<-(h.exit)` 等待 `node.close()` 后退出。
- 统一入口 `create(config)` 返回 `node`；每个 peer 关系独立密钥与凭证，`peers` 单表 + 节点级 `device`（linkURLs/services）：

```js
const node = await create({
  profiles: {
    default: { direct: { policy: "auto" } },           // 无 WebRTC（如 Node 未装 wrtc）时 create 报错，需显式 relay_only
    relayOnly: { direct: { policy: "relay_only" } },
  },
  defaultProfile: "default",
  peers: {
    alice: {
      identity: { private: "<hex>", public: "<hex>" }, // 我方在 alice 关系中的 key
      peerPublic: "<hex>",                             // alice 在该关系中的 key
      psk: "<hex>",
      whipURLs: ["wss://..."],                         // 有则出站拨号
    },
    bob: {
      identity: { private: "<hex>", public: "<hex>" },
      peerPublic: "<hex>",
      pairingCode: "123456",
      profile: "relayOnly",                            // 可选，缺省用 defaultProfile
    },
  },
  device: {
    linkURLs: ["wss://.../api/salt/link/{ep}/{token}"],
    services: {
      api: async (req) => new Response("hi " + await req.text(), { status: 200 }),
      web: "http://127.0.0.1:3000", // JS fetch 转发（Node 可直接访问本机端口）
    },
  },
});
const res = await node.fetch("http://api.alice.we.localhost:8080/dashboard", { method: "POST", body: "data" });
await node.close();
```

- `node.fetch(url, init)` 返回标准 `Response`（当前 body 缓冲为 Uint8Array）；`init` 支持 `method` / `headers` / `body`（string、Uint8Array、ArrayBuffer）。
- `peers` 必填；`identity`（我方 per-peer key）与 `peerPublic`（对方 per-peer key）每个 peer 独立；可选 `ip`（默认 `127.0.0.2`，校验合法 IP）用于该 peer 入站会话的 HTTP `RemoteAddr`（`ip:0`）；有 `whipURLs` 的 peer 创建 `relay.Manager`（出站）。
- 入站：`device` 存在时所有 peers 构成 allowlist；按 `KeyTag(peer.identity.public)` 分组建立 `AcceptConfig.Resolve` 映射（支持多个不同身份），`Verify` 按 `peerPublic` 匹配并校验 `psk`/`pairingCode`；同组 peer 使用各自 profile 推导出的 `transportMode`（`policy` 为 `relay_only` 时只宣告 relay、`direct_only` 时只宣告 direct，其余宣告 relay+direct），共享 identity 时必须一致。
- `device` 内部组合 `relay.ServeDevice` + `tunnel.Accept` + `relay.RunDirect`；`sdk.Node.Listen()` 返回入站裸流 listener，JS 侧用 `gateway.Node.ServeListener(ctx, node.Listen())` 挂 HTTP 服务；JS handler 经 syscall/js 桥接成 `http.Handler`（Request/Response → handlerResult），上游字符串走 JS `fetch` 转发（Node 可访问本机端口；浏览器受 CORS 约束）。
- `node.close()` 返回 Promise，取消所有 Manager、关闭会话/设备连接与 transport。
- 浏览器端复用 `relay.Manager` / `relay.RunDirect`（pion js/wasm）；Node 默认无 `RTCPeerConnection`，SDK 不自动 polyfill，调用方需在 `create()` 前自行注入（如 `wrtc`）后 Node 同样走 pion js/wasm 直连；没有 WebRTC 时不做隐式回退，`config_js.go` 对需要直连的 profile（`direct.policy` 非 `relay_only`）直接报错，只有显式 `relay_only` 可走中继。
- 测试：`browser/sdk_e2e_test.go`（Playwright：`create` + `node.fetch()` 访问 Go 节点、`create({device})` 暴露 handler）+ `browser/sdk_node_e2e_test.go`（Node wasm：同一节点同时出站 peer 与 `device`，验证 per-peer key、`fetch`、handler 与上游转发；`TestSDKNodeDirect` 在 `wrtc` 可用时由脚本自行预注入 polyfill 验证 Node 建立 WebRTC 直连）。
- 面向使用者的完整 API/配置说明见 [`sdk/js/README.md`](../sdk/js/README.md)。

## 16. 通用 Stream / TCP API（`sdk.Node`）

- `tunnel.Session` 提供 smux 双向字节流（`net.Conn` 支持 `CloseWrite`）；`sdk.Node.OpenStream(ctx, peer) (net.Conn, error)` 复用 peer 的活跃 inbound session 或 outbound Manager，直接打开一条裸 smux stream（不写前缀、不做 service 路由）。
- `sdk.Node.Listen() net.Listener` 返回节点级入站裸流 listener，接受所有 peer session 上好友发起的 stream；accepted conn 的 `RemoteAddr` 在配置了 peer IP 时为 `<peerIP>:0`。node 不再内置 services/HTTP，原生上层（`we`）直接用 `http.Server` 接该 listener 并按 Host 路由；JS SDK 用 `gateway.Node.ServeListener(ctx, ln)` 挂 HTTP 服务。
- JS SDK `device.services` 仍是纯 HTTP（handler function / 上游 URL），由 JS 桥接层在 `node.Listen()` 上运行 `gateway.Node` 实现，不暴露原始 stream/TCP 形态。
