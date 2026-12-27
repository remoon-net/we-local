# we-local 规格书

- 状态：done
- 更新：2026-12-17
- 相关：AGENTS.md、TASKS.md、docs/design.md

## 1. 目标
好友之间建立一条可靠、多路复用的点对点隧道：优先 WebRTC DataChannel 直连，直连失败经 salt-linker 的 WS 中继回退；WS 中继同时作为信令通道（text=加密控制信令，binary=数据）；KCP 层实现从 WS 数据通道到 WebRTC DataChannel 的无缝切换（不丢字节、不重建上层连接）。同一套核心同时跑在 Go 进程与浏览器（wasm）。

在隧道之上提供 HTTP 服务访问 SDK：通过 `<service>.<friend>.we.localhost` 或 `<friend>.we.localhost`（隐式主页服务 `@`）形式访问好友暴露的 HTTP 服务；Go 与 JS（浏览器 wasm / Node）均可作为访问方使用 `net.fetch()`，并可暴露本地服务给好友访问。

## 2. 范围
### 做（本期 = 阶段 0 + 阶段 1）
- Carrier 传输载体抽象（帧级）+ 内存实现
- Noise IK 握手 + record 加密（中继只能看密文）
- KCP 会话（消息模式）+ net.Conn 适配
- smux 多路复用（control stream + data stream，支持 stream `CloseWrite` 半关闭）
- 无缝切换（UseDirect：双载体可读，输出优先直连、失败回落中继）
- 以上均配单元测试（内存载体），且纯 Go 核心 `GOOS=js GOARCH=wasm` 编译通过

### 做（阶段 2，本期只列不改）
- WS 载体（`github.com/shynome/websocket`，阶段 2 起；阶段 4 由 coder/websocket 切换）+ salt-linker 设备侧 `/api/salt/link/{ep}/{token}` 与好友侧 `/api/salt/whip/{ep}` 接入
- WebRTC DataChannel 载体 + 加密信令（offer/answer/candidate 走 ws text）
- 浏览器端：wasm 载体注入（原生 WebSocket + RTCPeerConnection）+ Playwright 端到端（经 WS 中继建会话、升级到 WebRTC 直连并切换）

### 做（阶段 3）
- 直连策略：`auto` / `direct_only` / `relay_only`；`auto` 直连失败后台指数退避重试（1s→30s）
- 多 linker：设备侧同时连多个 link URL；好友侧按优先级依次拨号，失败/503/402/握手失败切换到下一个
- 会话恢复：直连断开（含中继已关闭场景）后由 manager 自动经中继重连重建 session，并重新按策略升级直连
- 会话调优：可配置 keepalive（interval/timeout）与空闲回收（按应用流活动计时，keepalive 不刷新空闲）
- 集成测试直接启动真实 salt-linker 进程（临时数据目录 + PocketBase API 配置 device/endpoint）

### 做（阶段 4：HTTP 服务访问 SDK）
- WebSocket 依赖切换为 `github.com/shynome/websocket`（支持浏览器 wasm）
- HTTP 封装 `gateway`（仓库内 JS SDK 使用；原生 `we` 直接基于 `sdk.Node.OpenStream`/`Listen` 自建 HTTP）：统一节点 `Node`（`NewNode(NodeConfig{Friends, Services, Upstreams, Domain, OpenStream})`）同时提供双向能力：
  - 出站：`Do(req)`/`Fetch(ctx, url)` 解析 `<service>.<friend>.we.localhost` 或 `<friend>.we.localhost`（隐式 `@`），每条 HTTP 请求开一条 smux stream，经 `http.Transport` 发起真实 HTTP/1.1 请求并返回 `http.Response`（支持流式 body）；`ProxyHandler()` 可挂为本地 `http.Handler`
  - 入站：`ServeSession(ctx, sess)` 按 `<service>` 查表分发到 `http.Handler`（支持上游反代）
- JS SDK（Go core 编译 wasm + 薄 JS 封装）：
  - 统一入口 `WeLocal.create(config)` → `node`：`peers` 单表按关系配置独立密钥（`identity` 我方 key / `peerPublic` 对方 key）、PSK/配对码与可选 `whipURLs` 出站；`profiles` 定义命名传输策略（`Direct`；握手宣告的 `TransportMode` 由 `Direct.Policy` 推导），`peers[name].profile` 引用（缺省 `defaultProfile`）；`device` 提供节点级 `linkURLs`/`services` 入站
  - `node.fetch(url, init?)` 返回标准 `Response`（浏览器与 Node）；`node.close()` 返回 Promise
  - `services` 支持 JS handler `(Request) => Response | Promise<Response>` 与上游 URL；入站按每个 peer 的 `KeyTag(identity.public)` 建 `Resolve` 映射，再按 `peerPublic` 匹配校验
  - 浏览器端继续复用 `relay.Manager` / `relay.RunDirect` / pion js/wasm；Node 端走 WS 中继（无 `RTCPeerConnection`，默认不尝试直连）
- 测试：Go SDK 单测（内存会话）；浏览器 Playwright 端到端与 Node wasm 端到端覆盖统一节点 `fetch` 与 `device` 暴露服务

### 做（后续阶段，本期只列不改）
- 好友管理、邀请配对、CLI/服务、web 面板

### 不做（Non-goals）
- 不做 VPN / TUN / 整网 IP
- 不做移动端（本期）
- 不修改 salt-linker（仅使用其现有 `/link` 与 `/whip` 端点）
- 不做中心化好友目录

## 3. 行为 / 用户场景
- 场景 1（回退）：两节点无法直连，经 salt-linker WS 中继建立会话，多路复用传输可靠数据
- 场景 2（升级）：会话在中继上运行，WebRTC DataChannel 建立后自动切到直连，上层流不断、不丢字节
- 场景 3（降级）：直连中途断开，自动回落中继继续传输
- 场景 4（浏览器）：浏览器节点经 WS 中继与 Go 节点建立会话，并升级到 WebRTC 直连
- 场景 5（策略/重试）：`auto` 首轮直连失败继续走中继并在后台重试；`direct_only` 超时关闭会话；`relay_only` 不尝试直连
- 场景 6（多 linker/恢复）：好友按优先级在多个 linker 间故障转移；直连断开且中继已关闭后 manager 自动重连重建会话
- 场景 7（空闲/keepalive）：长时间无应用流活动会话被回收；对端失联由 keepalive 超时检测
- 场景 8（Go/JS 访问方）：通过 `node.fetch("http://<service>.<friend>.we.localhost/...")` 或 Go `gateway.Node` 访问好友暴露的服务，GET/POST、请求头、响应头与 body 正常透传；未知 friend/service 返回错误
- 场景 9（JS 服务方）：JS 节点通过 `WeLocal.create({device: ...})` 暴露服务（JS handler 或上游 URL），支持多个入站好友，好友经隧道访问

## 4. 验收标准（必须可验证）
- AC-1：内存载体上能建立会话，多流并发可靠传输（单测）｜验证：`go test ./tunnel/...`
- AC-2：Noise IK 握手成功；record 密文不含明文可辨识字段；错误密钥握手失败（单测）｜验证：`go test ./tunnel/...`
- AC-3：会话运行中 UseDirect 切换载体，期间持续收发不丢字节、smux stream 不断开（单测）｜验证：`go test ./tunnel/...`
- AC-4：直连载体写失败后自动回落中继载体继续传输（单测）｜验证：`go test ./tunnel/...`
- AC-5：纯 Go 核心 `GOOS=js GOARCH=wasm go build ./...` 通过（阶段 1 起持续保证）
- AC-6（阶段 2）：两实例经 WS 中继建立会话，WebRTC DataChannel 建立后无缝切换到直连、ws 关闭｜验证：本地集成测试
- AC-7（阶段 2）：浏览器端（Playwright）经 WS 中继建立会话，升级到 WebRTC 直连后无缝切换｜验证：Playwright 端到端
- AC-8（阶段 3）：`relay_only` 不尝试直连；`direct_only` 直连失败/超时关闭会话；`auto` 直连失败保持中继并按退避后台重试直到成功｜验证：真实 salt-linker 集成测试
- AC-9（阶段 3）：设备侧同时连多个 linker；好友侧按优先级拨号，某 linker 不可用/503/402/握手失败自动切下一个｜验证：真实 salt-linker 集成测试
- AC-10（阶段 3）：直连断开且中继已关闭时会话结束，manager 自动经中继重连重建新 session 并重新升级直连，新 session 可传输｜验证：真实 salt-linker 集成测试
- AC-11（阶段 3）：可配置 keepalive interval/timeout 与 idle timeout；无应用活动达到 idle 关闭（ErrIdleTimeout），keepalive 不刷新 idle，失联由 keepalive 超时检测｜验证：`go test ./tunnel/...`
- AC-12（阶段 3）：集成测试拉起 `../salt-linker/salt-linker` 进程完成上述中继/直连/策略/故障转移/恢复验证｜验证：`go test ./relay/...`
- AC-13（阶段 4）：Go SDK `gateway.Node` 在内存会话上完成 `<service>.<friend>.we.localhost` 解析、`Do`/`ProxyHandler` 经 smux stream 访问 `ServeSession` 暴露的服务（GET/POST、headers、body、未知 friend/service 错误）｜验证：`go test ./gateway/...`
- AC-14（阶段 4）：浏览器 wasm 中 JS SDK `WeLocal.create` + `node.fetch()` 访问 Go 节点 `gateway.Node.ServeSession` 暴露的服务｜验证：`go test ./browser/...`（Playwright）
- AC-15（阶段 4）：JS SDK `WeLocal.create({peers, device})` 在浏览器/Node 中暴露服务（每 peer 独立密钥、`peers[name].profile` 选择直连/传输策略），访客经隧道访问成功｜验证：`go test ./browser/...`（Playwright + Node）
- AC-16（阶段 4）：WebSocket 依赖切换为 `github.com/shynome/websocket`，全量测试与 wasm 编译通过｜验证：`go test ./... && GOOS=js GOARCH=wasm go build ./...`

## 5. 约束
- 技术栈：Golang 1.27；依赖 flynn/noise、xtaci/kcp-go/v5、xtaci/smux（隧道多路复用）；hashicorp/yamux（salt-linker link 协议）；`github.com/shynome/websocket`、pion/webrtc/v4（阶段 2/4）；JS SDK 为 Go wasm + syscall/js
- 安全：中继只能看到密文；信令（SDP/配对码/PSK）加密后走 ws text；record 防重放（nonce 严格递增）；首次配对后交换 32 字节关系 PSK，后续握手用 Noise IKpsk2 认证，不使用 RelationshipID 作为凭据
- 依赖限制：不新增 Web 框架 / ORM；纯 Go 核心不 import 网络 / 文件系统 / PocketBase

## 6. 接口与数据契约
- Carrier：`ReadFrame(ctx)` / `WriteFrame(ctx, frame)` / `Close()`；扩展 `FrameCarrier`（区分 text/binary）、`TextFrameCarrier`（写 text）
- Session：`OpenStream` / `AcceptStream` → `net.Conn`（smux stream，支持 `CloseWrite` 半关闭）；`UseDirect(c Carrier)` 切换；`SendControl` / `RecvControl` 控制通道；`SessionConfig`（KeepAliveInterval / KeepAliveTimeout / IdleTimeout）；`SendPSK` / `RecvPSK` / `HasPSK`；`GeneratePSK()`
- 握手凭据：`DialConfig.PSK` / `AcceptConfig.PSK`（32 字节关系 PSK，Noise IKpsk2）；首次配对使用 `PairingCode`，之后由 `AcceptTarget.Verify` 返回 PSK
- 直连策略：`relay.Policy`（auto / direct_only / relay_only）；`RunDirect(ctx, sess, offerer, DirectConfig)`；`ConnectDirect` 单次尝试
- 多 linker/恢复：`relay.DeviceConfig.LinkURLs`；`relay.DialFailover`；`relay.Manager`（自动重连、按策略升级直连）
- 记录格式：`version(1) | kind(1) | nonce(8,BE) | AEAD`；详见 `docs/design.md`
- HTTP 服务访问（阶段 4）：
  - 逻辑主机：`<service>.<friend>.<domain>` 或 `<friend>.<domain>`（隐式 service `@`），默认 `domain = we.localhost`；`<service>` 为最左标签，`<friend>` 为次左标签
  - Go SDK `gateway.Node`：`NewNode(NodeConfig{Friends map[string]SessionSource, Services map[string]http.Handler, Upstreams map[string]string, Domain})`、`Do(req)`、`Fetch(ctx, url)`、`ProxyHandler()`、`ServeSession(ctx, sess *tunnel.Session)`、`Close()`
  - JS SDK：`WeLocal.create({profiles, defaultProfile?, peers, device?})` → `{fetch(url, init?), close()}`；`profiles[name]` 含 `direct`（`policy`/`timeout`/`retryMin`/`retryMax`/`includeLoopback`/`stun`）；`peers[name]` 含 `identity{private,public}`、`peerPublic`、`psk|pairingCode`、可选 `whipURLs`、`profile`；`device` 含 `linkURLs`、`services{name: handler|upstreamURL}` 等；`node.close()` 返回 Promise
  - 错误：未知 friend 返回 `ErrUnknownFriend`；未知/非法 host 返回 `ErrUnknownService`/`ErrInvalidHost`；未配置 service 返回 404，上游不可达返回 502
  - 通用 stream（we-local 底层）：`sdk.Node.OpenStream(ctx, peer)` 直接打开裸 smux stream（无前缀、无 service 路由，返回的 `net.Conn` 支持 `CloseWrite`）；`sdk.Node.Listen()` 返回入站裸流 `net.Listener`；`sdk` 不再内置 services，也不再内置 `Do`/`Fetch`；`gateway` 包仅作为仓库内 JS SDK（`device.services` / `node.fetch`）的 HTTP 封装，原生上层（如 `we`）直接使用 `OpenStream` / `Listen` 自建 HTTP

## 7. 未决问题
- [x] 真实 salt-linker 联调：集成测试直接启动 `../salt-linker/salt-linker` 进程（临时 `--dir` + PocketBase API 创建 user/device/endpoint）
- [x] KCP 上层 HTTP 层的范围：阶段 4 以 `<service>.<friend>.we.localhost` + `net.fetch()`/Go `gateway` 落地，每条 HTTP 请求一条 smux stream
- [x] Playwright 测试的运行方式：`go test ./browser/...` 内编译 wasm 并调用 `browser/e2e/run.mjs`（Playwright + 系统 Chromium/Chrome）
