# we-local

好友之间的 P2P 网络传输层，以及建立在其上的 HTTP 服务访问 SDK。

优先通过 WebRTC DataChannel 直连；直连不可用时回退到 salt-linker 的 WebSocket 中继；WS 中继同时充当加密信令通道。KCP 层负责在 WS 与 DataChannel 之间无缝切换（不丢字节、不重建上层连接）。同一套纯 Go 核心同时运行在原生 Go 进程与浏览器（wasm / Node）中。

访问地址形如 `http://<service>.<friend>.we.localhost:8080/...`：`<friend>` 是好友名，`<service>` 是好友暴露的服务名；`http://<friend>.we.localhost:8080/...` 直达好友主页（隐式 service `@`），显式 `home.<friend>.<domain>` 只是普通服务名。

# todo

添加对 hostc 的支持

## 特性

- **加密**：Noise IK（X25519 + ChaChaPoly + BLAKE2s）；首次配对后交换 32 字节关系 PSK，后续使用 IKpsk2 认证；中继只能看到密文
- **可靠多路复用**：KCP（消息模式）+ smux，每条 HTTP 请求一条 stream，支持 stream 半关闭
- **无缝切换**：中继 → 直连升级，直连断开自动回落中继，上层流不断
- **直连策略**：`auto` / `direct_only` / `relay_only`，`auto` 在后台指数退避重试直连
- **故障转移与恢复**：设备侧并发连接多个 linker，好友侧按顺序拨号；会话断开后自动经中继重连
- **统一节点 SDK**：Go (`sdk` / `gateway`) 与 JS（浏览器 wasm / Node）均可作为访问方与服务方
- **纯 Go 核心**：`carrier/`、`tunnel/`、`relay/`、`gateway/`、`sdk/` 均支持 `GOOS=js GOARCH=wasm`

## 架构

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

详见 [docs/design.md](docs/design.md)。

## 目录

| 目录       | 说明                                                                  |
| ---------- | --------------------------------------------------------------------- |
| `carrier/` | 传输载体抽象（帧级）与 内存 / WS / WebRTC DataChannel 实现            |
| `tunnel/`  | Noise 握手、record 加密、KCP、smux、无缝切换                          |
| `relay/`   | salt-linker 设备侧 / 好友侧接入、WebRTC 信令、直连策略与重连          |
| `gateway/` | HTTP 服务访问核心（逻辑主机路由、`Node`、smux stream 上的 HTTP/1.1）  |
| `sdk/`     | 可复用 Go 节点包；`sdk/cmd/welocal-wasm` + `sdk/js/` 为 JS SDK        |
| `browser/` | wasm 端到端测试（Playwright / Node）                                  |

## 快速开始（JS SDK）

在浏览器（wasm）或 Node.js 中访问好友的 HTTP 服务，或把自己的服务暴露给好友。

Node 默认没有 `RTCPeerConnection`，SDK 不自动 polyfill：需要 WebRTC 直连的 profile 需由调用方提前注入 `RTCPeerConnection`（如用 `wrtc`），否则 `create()` 报错；显式 `relay_only` 的 profile 走 WS 中继。

构建 wasm：

```sh
GOOS=js GOARCH=wasm go build -o sdk/js/welocal.wasm ./sdk/cmd/welocal-wasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" sdk/js/ # 旧版本在 misc/wasm/
```

使用：

```js
import { create } from "@remoon.net/we-local" // 或从仓库直接引用 "./sdk/js/index.js"

const node = await create({
  profiles: { default: { direct: { policy: "auto" } } },
  defaultProfile: "default",
  peers: {
    alice: {
      identity: { private: "<我方 X25519 私钥 hex>", public: "<我方公钥 hex>" },
      peerPublic: "<alice 公钥 hex>",
      psk: "<32 字节关系 PSK hex>",
      whipURLs: ["wss://linker.example/api/salt/whip/ep1"],
    },
  },
  device: {
    linkURLs: ["wss://linker.example/api/salt/link/ep1/token"],
    services: {
      api: async (req) => new Response("hi " + (await req.text())),
      web: "http://127.0.0.1:3000",
    },
  },
})

const res = await node.fetch("http://api.alice.we.localhost:8080/hello")
console.log(res.status, await res.text())
await node.close()
```

完整配置项（`profiles` / `defaultProfile` / `peers` / `device` / `domain`）、配对与 PSK 说明、限制见 [sdk/js/README.md](sdk/js/README.md)。

## 快速开始（Go SDK）

Go 侧使用 `sdk.NewNode` 组合 `relay.Manager`、设备接入构成完整节点，并通过 `OpenStream(ctx, peer)` 打开裸 stream、`Listen() net.Listener` 接收裸入站 stream；按需调用 `AddPeer` / `UpdatePeer` / `RemovePeer`、`SetProfiles`、`SetDeviceOptions`、`AddLinkURL` / `SetLinkURLs` 做命令式变更。`sdk.Node` 只暴露隧道与 `Listen` / `OpenStream`，HTTP over tunnel 由上层自行封装。连接状态可通过 `sdk.Node.PeerStatus(name)` / `PeerStatuses()` 查询（返回连接方向、`relay`/`direct` 传输与会话 ID）。`relay.ManagerConfig.OnDemand` 可启用按需连接：仅在 `Session` 等待时拨号，会话结束后不自动重连。同时支持在 we-local 的 JS SDK 中通过 `peers[name].onDemand` 配置按需连接，供浏览器端按需主动发起连接。`DeviceConfig` / `DeviceOptions` 的 `Session` 字段及拨号配置的 `Dial.Session` 可传入 `tunnel.SessionConfig` 控制会话空闲超时。

## 开发

| 用途          | 命令                                                                                    |
| ------------- | --------------------------------------------------------------------------------------- |
| 跑单个包测试  | `go test ./<pkg>/...`                                                                   |
| 跑全部测试    | `go test ./...`                                                                         |
| 构建          | `go build ./...`                                                                        |
| wasm 编译检查 | `GOOS=js GOARCH=wasm go build ./...`                                                    |
| Lint          | `gofmt -l . && go vet ./...`                                                            |
| 全量检查      | `go test ./... && go build ./... && GOOS=js GOARCH=wasm go build ./... && go vet ./...` |

- 浏览器端到端测试需先安装依赖：`npm -C browser/e2e install`；`go test ./browser/...` 会编译 wasm 并用 Playwright 在 Chromium 中运行
- 真实 salt-linker 集成测试（`relay/saltlinker_test.go`）依赖 `../salt-linker/salt-linker`，可用 `SALT_LINKER_BIN` 覆盖

## 文档

- [SPEC.md](SPEC.md)：需求与验收标准
- [docs/design.md](docs/design.md)：架构与协议设计
- [AGENTS.md](AGENTS.md)：开发约定与注意事项
- [CHANGELOG.md](CHANGELOG.md)：变更记录

## License

[MIT](LICENSE)
