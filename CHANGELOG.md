# Changelog

## [0.5.1] - 2026-12-27

- 变更: `gateway` / JS SDK 支持 `<friend>.<domain>` 隐式主页 service `@`；显式 `home.<friend>.<domain>` 仍为普通服务名 `home`

## [0.5.0] - 2026-12-27

- 变更: 隧道多路复用由 `hashicorp/yamux` 切换为 `github.com/xtaci/smux` v1.5.63（不兼容旧会话），stream 支持 `CloseWrite` 半关闭；keepalive 改由 control stream 内部 ping/pong 实现
- 变更: Go SDK `sdk.Node` 只保留隧道与 `OpenStream(ctx, peer)` / `Listen()`，移除内置 services 与 `sdk.Node.Do` / `Fetch`、`Config.Domain()`（不兼容变更）；未知 peer 返回 `sdk.ErrUnknownPeer`
- 变更: `gateway` 保留为 JS SDK（`node.fetch` / `device.services`）的 HTTP 封装，新增 `OpenStream` 回调接入 `sdk.Node.OpenStream`；原生上层（如 we）自行基于 `Listen` / `OpenStream` 实现 HTTP

## [0.4.0] - 2026-12-23

- 变更: profile 移除 `transportMode`（不兼容变更）
  - Go `sdk.Profile` 移除 `TransportMode` 字段；JS `profiles[name]` 移除 `transportMode`
  - 握手宣告的 `transport_mode` 改由 `direct.policy` 推导：`relay_only` → relay、`direct_only` → direct、`auto` → relay+direct
- 添加: 导出 `relay.ServeWhip` 与 `sdk.Node.HandleCarrier`，供上层复用 whip 握手与入站 carrier 处理
- 修复: Node 端无 `RTCPeerConnection` 时不再隐式回退 `relay_only`；SDK 不自动 polyfill，需要直连的 profile 在 `create()` 直接报错，显式 `relay_only` 走 WS 中继

## [0.3.1] - 2026-12-23

- 修复: `direct_only` 策略下禁止业务流经中继传输，应用流（`OpenStream` / `AcceptStream`）在直连建立前阻塞；隧道控制流与 keepalive 仍走中继以完成直连信令

## [0.3.0] - 2026-12-22

- 变更: SDK 传输配置改为命名 profiles（不兼容变更）
  - Go: 新增 `sdk.Profile`（`Direct` + `TransportMode`）、`Config.Profiles()` / `Config.DefaultProfile()`、`Node.SetProfiles()`；`PeerConfig.Profile` 引用 profile；移除节点/设备级 `Direct` / `TransportMode` 配置字段及 `PeerConfig.TransportMode`
  - JS SDK: 配置改为必填 `profiles` + `defaultProfile`，peer 使用 `profile` 引用；移除顶层、peer、device 上的 `direct` / `transportMode`
  - `Node.SetProfiles()` 更新后，直连策略或传输模式变化的好友会立即重启以应用新策略
- 添加: `relay.DeviceLink` / `relay.NewDeviceLink` 与 `sdk.Node.LinkStatuses()`，主动查询各 device link URL 是否已连接及最近错误（WS 与反向 SSH link 均支持）
- 添加: 单条隧道双向复用：`relay.ManagerConfig.OnSession` 回调出站会话给上层接受远程请求，gateway 的 peer session 优先复用活跃入站 session；无出站 manager 且无活跃入站连接时返回 `sdk.ErrPeerNotConnected`
- 修复: 入站连接按匹配好友的 profile 直连策略执行直连升级，未配置时才回退设备级策略，避免 `relay_only` 好友被对端升级为直连
- 变更: 完善 JS SDK npm 包发布配置（`exports` / `files` / `homepage` / `repository` / `bugs` / `engines` / `publishConfig`）

## [0.2.4] - 2026-12-22

- 添加: 设备侧 linker 支持反向 SSH 隧道（`ssh://user:pass@sshd.host:22/80/127.0.0.1`）
- 变更: wasm（浏览器/Node）不支持 `ssh://` link URL，配置解析时忽略并输出 `console.warn`

## [0.2.3] - 2026-12-22

- 移除: 定时 ping 相关接口（`PeerConfig.PingInterval`、`tunnel.Session.Ping`、JS SDK `pingInterval`）；保留 `OnDemand` 按需连接与会话空闲超时配置

## [0.2.2] - 2026-12-21

- 添加: `relay.ManagerConfig.OnDemand` 按需连接模式
- 添加: `sdk.PeerConfig.PingInterval`（0-120s）定时 ping，触发按需连接并发送隧道级 yamux ping 刷新空闲计时
- 添加: `DeviceConfig` / `DeviceOptions` 支持 `SessionConfig`，`tunnel.Session.Ping()` 支持隧道级 ping
- 添加: JS SDK 支持 `onDemand` / `pingInterval` 配置

## [0.2.1] - 2026-12-21

- 添加: `relay.Manager.Status()` 与 `sdk.Node.PeerStatus()` / `PeerStatuses()` 连接状态查询（连接方向、`relay`/`direct` 传输与会话 ID）

## [0.2.0] - 2026-12-21

- 变更: 模块路径改为 `remoon.net/we-local`
- 变更: 默认逻辑域名改为 `we.localhost`
- 变更: 统一项目标识为 `we-local` / `welocal`（协议 prologue 与派生标签、DataChannel label、whip subprotocol `welocal-v1`、wasm 入口 `sdk/cmd/welocal-wasm` 与产物 `welocal.wasm` 等）
- 添加: `sdk` 支持自定义 `domain` 配置与配对模式
- 添加: JS SDK 支持 `domain` 配置，发布 npm 包 `@remoon.net/we-local`（别名包 `we-local`）
- 添加: README 与 JS SDK 文档
- 修复: 传输模式为 0 时拒绝连接并告警

## [0.1.0] - 2026-12-18

首个版本：好友间 P2P 隧道与 HTTP 服务访问 SDK。

- 添加: Noise IK（X25519 + ChaChaPoly + BLAKE2s）握手、record 加密、KCP、yamux 多路复用；首次配对后交换 32 字节关系 PSK，后续使用 IKpsk2 认证
- 添加: 传输载体抽象（内存 / WS 中继 / WebRTC DataChannel），直连失败时经 salt-linker WS 中继回退，支持中继到直连无缝切换、直连策略（auto / direct_only / relay_only）、断线重连与多 linker 故障转移
- 添加: gateway HTTP 服务访问 SDK，统一 `gateway.Node`（`Do` / `Fetch` / `ProxyHandler` / `ServeSession` / `Close`），按 `<service>.<friend>.we.localhost` 路由到好友隧道
- 添加: 可复用 Go 节点包 `sdk`（`Config` interface 初始配置 + 命令式 `AddPeer` / `UpdatePeer` / `RemovePeer`、`SetDeviceOptions`、`LinkURL` 与 `Services` 操作），peer 支持可选来源 IP（默认 `127.0.0.2`）
- 添加: JS SDK（`sdk/cmd/welocal-wasm` wasm + `sdk/js/index.js` ESM 封装），统一 `create(config)` → `node.fetch` / `node.close`，`peers` 单表按关系配置独立密钥，`device` 配置入站 linkURLs 与 services
- 添加: 浏览器端 Playwright 与 Node 端 wasm 端到端测试
- 添加: MIT 协议
