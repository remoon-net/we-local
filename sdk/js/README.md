# we-local JS SDK

在浏览器（wasm）和 Node.js 中访问好友暴露的 HTTP 服务，或把自己的服务暴露给好友。

- 逻辑地址：`http://<service>.<friend>.we.localhost[:port]/...` 或 `http://<friend>.we.localhost[:port]/...`（隐式主页服务 `@`）
- 统一入口：`create(config)` → `node`，一个节点可同时作为访问方（`peers` 带 `whipURLs`）和服务方（`device`）
- 访问：`node.fetch(url, init?)`
- 关闭：`await node.close()`

WebRTC 直连、WS 中继、Noise、KCP、smux 等协议都复用 Go 核心；JS 层只负责配置传递、Request/Response 桥接和 JS handler 调度。

## 构建

```sh
GOOS=js GOARCH=wasm go build -o sdk/js/welocal.wasm ./sdk/cmd/welocal-wasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" sdk/js/ # 旧版本在 misc/wasm/
```

`sdk/js/` 下需要同时有 `index.js`、`welocal.wasm`、`wasm_exec.js`；产物不提交。

## 加载

`sdk/js/index.js` 自动加载同目录的 `welocal.wasm` 和 `wasm_exec.js`（与 `well-jsnet` 类似：配置传给 Go，由 Go `main` 解析并返回 `result` Promise）：

```js
// 作为 npm 包使用（`npm i @remoon.net/we-local`，或别名 `npm i we-local`）：
import { create } from "@remoon.net/we-local";

// 或从仓库直接引用：
// import { create } from "./sdk/js/index.js";

const node = await create({ /* ... */ });
```

- 每次 `create(config)` 启动独立的 wasm 实例（编译后的 `WebAssembly.Module` 会缓存复用），`node.close()` 完成清理后该实例退出。
- 也可显式指定地址：`create(config, wasmUrl, wasmExecUrl)`，相对路径按 `index.js` 所在位置解析。
- 浏览器直接 `import`：需正确 MIME（`.wasm` 为 `application/wasm`，`.js` 为 JavaScript）；不支持 `compileStreaming` 或 MIME 不对时自动回退到 `arrayBuffer`。
- Node.js 22+（已在 Node 24 验证）直接 `import` 即可，`index.js` 会自动补齐 `fs`/`path` 等 wasm 运行时所需全局；无需手动 `eval(wasm_exec.js)` 或实例化 wasm。

浏览器自带 `RTCPeerConnection`。Node 默认没有，SDK 不会自动 polyfill：需要 WebRTC 直连时由调用方在 `create()` 之前自行注入（例如安装 `wrtc` 后把 `window` / `RTCPeerConnection` 等挂到 `globalThis`）；没有 `RTCPeerConnection` 时不会隐式回退，需要直连的 profile（`direct.policy` 为 `auto` / `direct_only` 或缺省）会让 `create()` 直接报错，只有显式 `relay_only` 的 profile 可正常走中继。

## 统一节点：`create(config)`

```js
const node = await create({
  profiles: {
    default: { direct: { policy: "auto" } },
    relayOnly: { direct: { policy: "relay_only" } },
  },
  defaultProfile: "default",

  // 每个 peer 关系各自的密钥与凭证
  peers: {
    alice: {
      // 我方在 alice 关系里的 X25519 密钥对；每个 peer 用不同的
      identity: { private: "<hex>", public: "<hex>" },
      peerPublic: "<alice 的公钥 hex>",
      psk: "<32-byte hex>",       // 已有关联密钥时使用；与 pairingCode 二选一
      // pairingCode: "123456",   // 首次配对时使用
      whipURLs: ["wss://linker.example/api/salt/whip/ep1"], // 有则主动拨号（出站）
      offerer: true,              // 可选，默认 true
      // onDemand: true,          // 可选，仅在 fetch 时按需建立连接
    },
    bob: {
      identity: { private: "<hex>", public: "<hex>" },
      peerPublic: "<bob 的公钥 hex>",
      pairingCode: "123456",
      profile: "relayOnly",       // 可选，缺省使用 defaultProfile
      // 无 whipURLs：只接受 bob 入站
    },
  },

  // 可选：作为设备接受入站
  device: {
    linkURLs: ["wss://linker.example/api/salt/link/ep1/token"],
    services: {
      "@": async (req) => new Response("homepage"),
      api: async (req) => new Response("hi " + await req.text()),
      web: "http://127.0.0.1:3000",
    },
  },
});

const res = await node.fetch("http://api.alice.we.localhost:8080/dashboard", {
  method: "POST",
  headers: { "X-Test": "1" },
  body: "hello",
});
console.log(res.status, res.headers.get("content-type"), await res.text());

await node.close();
```

- `peers` 必填，至少一项；每个 peer 必须有自己的 `identity`（我方在该关系中的密钥）和 `peerPublic`（对方在该关系中的公钥）。
- 没有 `device` 时，至少有一个 peer 需要提供 `whipURLs`（否则节点没有可用连接）。
- 配置了 `device` 时，`peers` 即入站 allowlist：按每个 peer 的 `identity.public` 计算 `KeyTag` 建 `Resolve` 映射，内部再按 `peerPublic` 校验对方身份及 `psk`/`pairingCode`。
- 一个 peer 同时有 `identity` 和 `peerPublic` 即可覆盖出站（`whipURLs`）与入站（`device`）两个方向。

### 节点级配置

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `domain` | `string` | `we.localhost` | 逻辑主机后缀（如 `local.test`） |
| `profiles` | `Record<string, ProfileConfig>` | — | 必填，命名传输策略（`direct` 直连配置） |
| `defaultProfile` | `string` | `"default"`（若存在）/ 唯一 profile | 未指定 `profile` 的 peer 使用的 profile |
| `peers` | `Record<string, PeerConfig>` | — | 必填，每个 peer 关系一份配置 |
| `device` | `DeviceConfig` | — | 可选，节点级入站监听与服务配置 |

### `ProfileConfig`

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `direct` | `DirectConfig` | 浏览器 `auto` / Node `relay_only` | 该 profile 的直连配置，出站与入站都使用它 |

握手宣告的传输能力由 `direct.policy` 推导，不需要单独配置：`relay_only` → `relay`、`direct_only` → `direct`、`auto`（或缺省）→ `relay+direct`。

### `PeerConfig`

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `identity` | `{private, public}` | — | 必填，我方在该 peer 关系里的 X25519 密钥对（hex）；每个 peer 应不同 |
| `peerPublic` | `string` | — | 必填，对方在该 peer 关系里的公钥（hex） |
| `ip` | `string` | `127.0.0.2` | 可选，该 peer 入站请求在 HTTP 层的来源 IP（`r.RemoteAddr` 显示为 `<ip>:0`） |
| `psk` | `string` | — | 关系 PSK（32 字节 hex），用于 Noise IKpsk2 |
| `pairingCode` | `string` | — | 首次配对码；传入 `psk` 时不校验；与 `psk` 至少提供一个 |
| `whipURLs` / `whipURL` | `string[]` / `string` | — | 可选，salt-linker 好友侧 whip URL；提供则创建出站 `relay.Manager`，按顺序故障转移 |
| `profile` | `string` | `defaultProfile` | 该 peer 使用的 profile 名称 |
| `offerer` | `boolean` | `true` | 出站是否发起 WebRTC offer；服务方始终为 `false` |
| `onDemand` | `boolean` | `false` | 按需连接：仅在 `fetch` 等待会话时拨号，会话结束后不自动重连 |
| `handshakeTimeout` | `number` | `10000` | 出站握手超时（毫秒） |
| `reconnectMin` / `reconnectMax` | `number` | Manager 默认 1s / 30s | 出站重连退避（毫秒） |

### `DirectConfig`

| 字段 | 说明 |
| --- | --- |
| `policy` | `"auto"`（默认） / `"direct_only"` / `"relay_only"`（无 WebRTC 的 Node 需显式使用） |
| `timeout` | 单次直连尝试超时（毫秒） |
| `retryMin` / `retryMax` | `auto` 后台重试退避（毫秒） |
| `includeLoopback` | 是否加入 loopback ICE candidate（本地测试用） |
| `stun` | STUN URL 数组；空数组表示只用 host candidate |

### `node`

| 方法 | 说明 |
| --- | --- |
| `fetch(input, init?)` | 返回 `Promise<Response>`。`input` 为 URL 字符串或 `URL`；`init.method` 默认 `GET`；`init.headers` 支持任意 `HeadersInit`；`init.body` 支持 `string`、`Uint8Array`、`ArrayBuffer`（当前响应体缓冲为字节后构造 `Response`，暂不支持 `ReadableStream` 流式响应） |
| `close()` | 返回 `Promise<void>`；取消重连、关闭会话/设备连接与 transport |

### URL 规则

- Host 格式为 `<service>.<friend>.<domain>`（标签数 = domain 标签数 + 2）或 `<friend>.<domain>`（标签数 = domain 标签数 + 1，隐式 service=`@`）。
- 逻辑主机后缀由 `create({ domain })` 配置，默认 `we.localhost`。
- `<service>` 为最左标签，`<friend>` 为次左标签，大小写不敏感，端口/末尾点会被忽略；显式 `home.<friend>.<domain>` 只是普通服务名 `home`，不映射主页。
- 例：`http://grafana.alice.we.localhost:8080/api` → service=`grafana`，friend=`alice`；`http://alice.we.localhost/` → service=`@`，friend=`alice`。
- `node.fetch` 只接受 `http` scheme；未知 friend 或非法 host 会 reject；服务方未配置该 service 返回 `404`。

## 服务方配置：`device`

`device` 是节点级入站监听配置（`linkURLs` / `services`）；入站好友的身份与凭证统一来自 `peers` 表（每个 peer 各自的 `identity`/`peerPublic`/`psk`/`pairingCode`）。

```js
const node = await create({
  profiles: {
    default: { direct: { policy: "auto" } },
  },
  peers: {
    bob: {
      identity: { private: "<hex>", public: "<hex>" },
      peerPublic: "<hex>",
      psk: "<32-byte hex>",
    },
    carol: {
      identity: { private: "<hex>", public: "<hex>" },
      peerPublic: "<hex>",
      pairingCode: "123456",
    },
  },
  device: {
    linkURLs: ["wss://linker.example/api/salt/link/ep1/token"],
    backoffMin: 1000,              // 可选，linker 重连退避（毫秒）
    backoffMax: 30000,
    services: {
      api: async (req) => new Response("echo:" + await req.text(), {
        status: 201,
        headers: { "x-from": "js" },
      }),
      web: "http://127.0.0.1:3000",
    },
  },
});
```

### `DeviceConfig`

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `linkURLs` / `linkURL` | `string[]` / `string` | — | 必填，设备侧 salt-linker link URL；会并发连接多个 linker。浏览器/Node 的 wasm 不支持 `ssh://`，此类地址会被忽略并输出 `console.warn`（原生 Go SDK 支持反向 SSH 隧道） |
| `services` | `Record<string, Function \| string>` | — | 必填；值为 JS handler 或上游 URL 字符串 |
| `handshakeTimeout` | `number` | `10000` | 握手超时（毫秒） |
| `backoffMin` / `backoffMax` | `number` | relay 默认 1s / 30s | link WS 重连退避（毫秒） |

### `services`

- **JS handler**：`(req: Request) => Response | Promise<Response>`。
  - Go 侧把请求（method、headers、body、逻辑 URL）构造成标准 `Request`，调用 handler 后把 `Response` 的 status、headers、body 写回隧道。
  - 请求 URL 形如 `http://<service>.<friend>.<domain>/path?query` 或 `http://<friend>.<domain>/path?query`（service=`@`）。
- **上游 URL 字符串**：如 `"http://127.0.0.1:3000"` 或 `"127.0.0.1:3000"`。
  - 由 JS `fetch` 转发，路径与 query 拼接到上游；上游不可达返回 `502`。
  - Node 可直接访问 `127.0.0.1` 端口；浏览器受同源/CORS 限制。

`create` 内部组合 `sdk.Node`（+ `relay.Manager`、`relay.ServeDevice` / `tunnel.Accept` / `relay.RunDirect`）；`node.fetch` 与 `device.services` 由 `gateway.Node` 基于 `node.OpenStream` / `node.Listen()` 实现：出站每请求用 `node.OpenStream` 开流，入站通过 `ServeListener(ctx, node.Listen())` 挂在裸流 listener 上。

## 配对与 PSK 说明

- 每个 peer 关系使用独立密钥对：`peers[name].identity` 是我方在该关系中的 key，`peers[name].peerPublic` 是对方在该关系中的 key。
- 首次配对：配置 `pairingCode`，Noise IK 握手会校验该配对码。
- 已配对：配置 32 字节 hex 的 `psk`，后续握手使用 Noise IKpsk2，不再校验 `pairingCode`。
- `peers[name].psk` 优先于 `pairingCode`。
- 当前 JS SDK **不会自动交换/持久化 PSK**；首次配对后如需升级为 PSK 认证，需要上层按现有 Go 流程处理（`Session.SendPSK` / `RecvPSK`）后再把 `psk` 配置到下一次连接。
- 服务方按已认证的会话身份接受好友请求（`peers` 按 `KeyTag(identity.public)` 路由，再按 `peerPublic` 匹配）；URL 里的 `<friend>` 标签仅用于访问方路由，服务方不以此做授权。

## 限制

- `node.fetch()` 响应体当前是缓冲后构造的 `Response`，不支持流式读取（SSE / 边下边用）。
- 浏览器中不能直接访问裸 `http://<service>.<friend>.we.localhost`（也无法监听本地端口）；请在页面/Worker 代码里调用 `node.fetch()`。
- 浏览器内 JS 上游 URL 受 CORS 约束；需要无 CORS 转发时用 JS handler 自行 `fetch`，或在 Node 中使用上游 URL。
- 浏览器里 `device` 不能接收真实端口监听，但可以通过 salt-linker link WS 暴露服务；Node 默认没有 `RTCPeerConnection`，调用方自行 polyfill 后同样可走 WebRTC 直连；没有 `RTCPeerConnection` 时需要直连的 profile 会在 `create()` 报错，需显式用 `relay_only` 走 WS 中继。
- wasm 环境不支持 `ssh://` link URL（需要原始 TCP + SSH 客户端）：配置中会忽略这些地址并输出 `console.warn`。

## 验证

```sh
go test ./browser/... -run 'TestSDK(Browser|Node)FetchAndListen'
```

- `TestSDKBrowserFetchAndListen`：Playwright 浏览器中 `create` + `node.fetch()` 访问 Go 节点，以及浏览器 `create({device})` 暴露 JS handler 服务。
- `TestSDKNodeFetchAndListen`：Node 加载 wasm，验证同一节点同时包含出站 peer 与 `device` 时的 `node.fetch()`、JS handler 与上游 URL 转发。
