# well-net JS SDK

在浏览器（wasm）和 Node.js 中访问好友暴露的 HTTP 服务，或把自己的服务暴露给好友。

- 逻辑地址：`http://<service>.<friend>.well.localhost[:port]/...`（默认 domain 为 `well.localhost`）
- 统一入口：`WellNet.create(config)` → `node`，一个节点可同时作为访问方（`peers` 带 `whipURLs`）和服务方（`device`）
- 访问：`node.fetch(url, init?)`
- 关闭：`await node.close()`

WebRTC 直连、WS 中继、Noise、KCP、yamux 等协议都复用 Go 核心；JS 层只负责配置、Request/Response 桥接和 JS handler 调度。

## 构建

```sh
GOOS=js GOARCH=wasm go build -o wellnet.wasm ./sdk/cmd/wellnet-wasm
```

还需要 Go 自带的 `wasm_exec.js`：

- `$(go env GOROOT)/lib/wasm/wasm_exec.js`（旧版本在 `misc/wasm/`）

产物 `wellnet.wasm` 不提交。

## 加载

加载后 Go 会在 `globalThis.WellNet` 上注册 SDK。`go.run()` 返回的 Promise 不会 resolve（SDK 需要常驻），不要 `await` 它。

### 浏览器

```html
<script src="wasm_exec.js"></script>
<script type="module">
  const go = new Go();
  const { instance } = await WebAssembly.instantiateStreaming(
    fetch("wellnet.wasm"),
    go.importObject,
  );
  void go.run(instance);

  while (!globalThis.WellNet) {
    await new Promise((r) => setTimeout(r, 0));
  }

  const node = await WellNet.create({ /* ... */ });
</script>
```

也可以直接使用 `sdk/js/index.js`（ESM 薄封装，前提是 wasm 已经加载）：

```js
import { create } from "./sdk/js/index.js";

const node = await create({ /* ... */ });
```

### Node.js

需要 Node 22+（全局 `WebSocket` / `Request` / `Response` / `Headers`；已在 Node 24 验证）。

```js
import fs from "node:fs";
import path from "node:path";
import util from "node:util";

globalThis.fs = fs;
globalThis.path = path;
globalThis.TextEncoder = util.TextEncoder;
globalThis.TextDecoder = util.TextDecoder;
globalThis.performance ??= performance;

(0, eval)(fs.readFileSync("wasm_exec.js", "utf8"));

const go = new Go();
const bytes = fs.readFileSync("wellnet.wasm");
const { instance } = await WebAssembly.instantiate(bytes, go.importObject);
void go.run(instance);

while (!globalThis.WellNet) {
  await new Promise((r) => setTimeout(r, 0));
}
```

Node 没有 `RTCPeerConnection`。`direct.policy` 未显式指定时，JS SDK 在 Node 中默认使用 `relay_only`，在浏览器中默认使用 `auto`。

## 统一节点：`WellNet.create(config)`

```js
const node = await WellNet.create({
  domain: "well.localhost", // 可选
  direct: { policy: "auto" }, // 节点默认直连策略，可被 peer/device 覆盖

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
    },
    bob: {
      identity: { private: "<hex>", public: "<hex>" },
      peerPublic: "<bob 的公钥 hex>",
      pairingCode: "123456",
      transportMode: "relay",     // 可选，覆盖 device.transportMode（入站生效）
      // 无 whipURLs：只接受 bob 入站
    },
  },

  // 可选：作为设备接受入站
  device: {
    linkURLs: ["wss://linker.example/api/salt/link/ep1/token"],
    services: {
      api: async (req) => new Response("hi " + await req.text()),
      web: "http://127.0.0.1:3000",
    },
    transportMode: "relay+direct",
  },
});

const res = await node.fetch("http://api.alice.well.localhost:8080/dashboard", {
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
| `domain` | `string` | `well.localhost` | 逻辑主机后缀 |
| `direct` | `DirectConfig` | 浏览器 `auto` / Node `relay_only` | 默认直连配置；`peers[name].direct` / `device.direct` 可覆盖 |
| `peers` | `Record<string, PeerConfig>` | — | 必填，每个 peer 关系一份配置 |
| `device` | `DeviceConfig` | — | 可选，节点级入站监听与服务配置 |

### `PeerConfig`

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `identity` | `{private, public}` | — | 必填，我方在该 peer 关系里的 X25519 密钥对（hex）；每个 peer 应不同 |
| `peerPublic` | `string` | — | 必填，对方在该 peer 关系里的公钥（hex） |
| `psk` | `string` | — | 关系 PSK（32 字节 hex），用于 Noise IKpsk2 |
| `pairingCode` | `string` | — | 首次配对码；传入 `psk` 时不校验；与 `psk` 至少提供一个 |
| `whipURLs` / `whipURL` | `string[]` / `string` | — | 可选，salt-linker 好友侧 whip URL；提供则创建出站 `relay.Manager`，按顺序故障转移 |
| `transportMode` | `string \| number` | `device.transportMode` | 可选，覆盖该 peer 的入站 `transportMode` |
| `direct` | `DirectConfig` | 节点 `direct` | 该 peer 出站直连策略与重试 |
| `offerer` | `boolean` | `true` | 出站是否发起 WebRTC offer；服务方始终为 `false` |
| `handshakeTimeout` | `number` | `10000` | 出站握手超时（毫秒） |
| `reconnectMin` / `reconnectMax` | `number` | Manager 默认 1s / 30s | 出站重连退避（毫秒） |

### `DirectConfig`

| 字段 | 说明 |
| --- | --- |
| `policy` | `"auto"`（浏览器默认） / `"direct_only"` / `"relay_only"` |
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

- Host 格式必须为 `<service>.<friend>.<domain>`，标签数 = domain 标签数 + 2。
- 默认 `domain = well.localhost`；可传 `domain` 改用自定义后缀。
- `<service>` 为最左标签，`<friend>` 为次左标签，大小写不敏感，端口/末尾点会被忽略。
- 例：`http://grafana.alice.well.localhost:8080/api` → service=`grafana`，friend=`alice`。
- `node.fetch` 只接受 `http` scheme；未知 friend 或非法 host 会 reject；服务方未配置该 service 返回 `404`。

## 服务方配置：`device`

`device` 是节点级入站监听配置（`linkURLs` / `services`）；入站好友的身份与凭证统一来自 `peers` 表（每个 peer 各自的 `identity`/`peerPublic`/`psk`/`pairingCode`）。

```js
const node = await WellNet.create({
  direct: { policy: "auto" },
  peers: {
    bob: {
      identity: { private: "<hex>", public: "<hex>" },
      peerPublic: "<hex>",
      psk: "<32-byte hex>",
      transportMode: "relay+direct", // 可选，覆盖 device.transportMode
    },
    carol: {
      identity: { private: "<hex>", public: "<hex>" },
      peerPublic: "<hex>",
      pairingCode: "123456",
    },
  },
  device: {
    linkURLs: ["wss://linker.example/api/salt/link/ep1/token"],
    transportMode: "relay+direct", // 可选，默认 relay+direct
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
| `linkURLs` / `linkURL` | `string[]` / `string` | — | 必填，设备侧 salt-linker link URL；会并发连接多个 linker |
| `services` | `Record<string, Function \| string>` | — | 必填；值为 JS handler 或上游 URL 字符串 |
| `transportMode` | `string \| number` | `relay+direct` | 入站默认 `"relay"` / `"direct"` / `"relay+direct"`（也接受 `both`、`auto` 或位掩码）；`peers[name].transportMode` 可覆盖 |
| `handshakeTimeout` | `number` | `10000` | 握手超时（毫秒） |
| `direct` | `DirectConfig` | 节点 `direct` | 服务方 `RunDirect(..., offerer=false)` 配置 |
| `backoffMin` / `backoffMax` | `number` | relay 默认 1s / 30s | link WS 重连退避（毫秒） |

### `services`

- **JS handler**：`(req: Request) => Response | Promise<Response>`。
  - Go 侧把请求（method、headers、body、逻辑 URL）构造成标准 `Request`，调用 handler 后把 `Response` 的 status、headers、body 写回隧道。
  - 请求 URL 形如 `http://<service>.<friend>.<domain>/path?query`。
- **上游 URL 字符串**：如 `"http://127.0.0.1:3000"` 或 `"127.0.0.1:3000"`。
  - 由 JS `fetch` 转发，路径与 query 拼接到上游；上游不可达返回 `502`。
  - Node 可直接访问 `127.0.0.1` 端口；浏览器受同源/CORS 限制。

`WellNet.create` 内部组合 `gateway.Node`（双向）+ `relay.Manager`（有 `whipURLs` 的 peer）+ `relay.ServeDevice` / `tunnel.Accept` / `gateway.Node.ServeSession`（device）+ `relay.RunDirect`。

## 配对与 PSK 说明

- 每个 peer 关系使用独立密钥对：`peers[name].identity` 是我方在该关系中的 key，`peers[name].peerPublic` 是对方在该关系中的 key。
- 首次配对：配置 `pairingCode`，Noise IK 握手会校验该配对码。
- 已配对：配置 32 字节 hex 的 `psk`，后续握手使用 Noise IKpsk2，不再校验 `pairingCode`。
- `peers[name].psk` 优先于 `pairingCode`。
- 当前 JS SDK **不会自动交换/持久化 PSK**；首次配对后如需升级为 PSK 认证，需要上层按现有 Go 流程处理（`Session.SendPSK` / `RecvPSK`）后再把 `psk` 配置到下一次连接。
- 服务方按已认证的会话身份接受好友请求（`peers` 按 `KeyTag(identity.public)` 路由，再按 `peerPublic` 匹配）；URL 里的 `<friend>` 标签仅用于访问方路由，服务方不以此做授权。

## 限制

- `node.fetch()` 响应体当前是缓冲后构造的 `Response`，不支持流式读取（SSE / 边下边用）。
- 浏览器中不能直接访问裸 `http://<service>.<friend>.well.localhost`（也无法监听本地端口）；请在页面/Worker 代码里调用 `node.fetch()`。
- 浏览器内 JS 上游 URL 受 CORS 约束；需要无 CORS 转发时用 JS handler 自行 `fetch`，或在 Node 中使用上游 URL。
- 浏览器里 `device` 不能接收真实端口监听，但可以通过 salt-linker link WS 暴露服务；Node 同样走 WS 中继（无 `RTCPeerConnection`）。

## 验证

```sh
go test ./browser/... -run 'TestSDK(Browser|Node)FetchAndListen'
```

- `TestSDKBrowserFetchAndListen`：Playwright 浏览器中 `WellNet.create` + `node.fetch()` 访问 Go 节点，以及浏览器 `create({device})` 暴露 JS handler 服务。
- `TestSDKNodeFetchAndListen`：Node 加载 wasm，验证同一节点同时包含出站 peer 与 `device` 时的 `node.fetch()`、JS handler 与上游 URL 转发。
