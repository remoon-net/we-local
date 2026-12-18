# Changelog

## [0.1.0] - 2026-12-18

首个版本：好友间 P2P 隧道与 HTTP 服务访问 SDK。

- 添加: Noise IK（X25519 + ChaChaPoly + BLAKE2s）握手、record 加密、KCP、yamux 多路复用；首次配对后交换 32 字节关系 PSK，后续使用 IKpsk2 认证
- 添加: 传输载体抽象（内存 / WS 中继 / WebRTC DataChannel），直连失败时经 salt-linker WS 中继回退，支持中继到直连无缝切换、直连策略（auto / direct_only / relay_only）、断线重连与多 linker 故障转移
- 添加: gateway HTTP 服务访问 SDK，统一 `gateway.Node`（`Do` / `Fetch` / `ProxyHandler` / `ServeSession` / `Close`），按 `<service>.<friend>.well.localhost` 路由到好友隧道
- 添加: 可复用 Go 节点包 `sdk`（`Config` interface 初始配置 + 命令式 `AddPeer` / `UpdatePeer` / `RemovePeer`、`SetDeviceOptions`、`LinkURL` 与 `Services` 操作），peer 支持可选来源 IP（默认 `127.0.0.2`）
- 添加: JS SDK（`sdk/cmd/wellnet-wasm` wasm + `sdk/js/index.js` ESM 封装），统一 `create(config)` → `node.fetch` / `node.close`，`peers` 单表按关系配置独立密钥，`device` 配置入站 linkURLs 与 services
- 添加: 浏览器端 Playwright 与 Node 端 wasm 端到端测试
- 添加: MIT 协议
