# well-net JS SDK

在浏览器（wasm）和 Node.js 中访问好友暴露的 HTTP 服务，或把自己的服务暴露给好友。

- 逻辑地址：`http://<service>.<friend>.well.localhost[:port]/...`（默认 domain 为 `well.localhost`）
- 统一入口：`WellNet.create(config)` → `node`，一个节点可同时作为访问方（`friends`）和服务方（`device`）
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
  identity: {
    private: "<hex>",
    public: "<hex>",
  },
  direct: { policy: "auto" }, // 节点默认直连策略，可被 friend/device 覆盖

  // 可选：作为访问方
  friends: {
    alice: {
      whipURLs: ["wss://linker.example/api/salt/whip/ep1"],
      peerPublic: "<hex>",
      psk: "<32-byte hex>",       // 已有关联密钥时使用；与 pairingCode 二选一
      // pairingCode: "123456",   // 首次配对时使用
      offerer: true,              // 可选，默认 true
    },
  },

  // 可选：作为服务方
  device: {
    linkURLs: ["wss://linker.example/api/salt/link/ep1/token"],
    peers: {
      bob: {
        public: "<hex>",          // 允许入站的好友公钥
        psk: "<32-byte hex>",     // 或 pairingCode: "123456"
      },
    },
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

`friends` 和 `device` 至少提供一个；两者同时配置时，同一个节点可以一边访问好友、一边接受好友访问。

### 节点级配置

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `domain` | `string` | `well.localhost` | 逻辑主机后缀 |
| `identity` | `{private, public}` | — | 节点 X25519 身份（hex）；作为 `device` 时必填；`friends[name]` 可单独覆盖 |
| `direct` | `DirectConfig` | 浏览器 `auto` / Node `relay_only` | 默认直连配置；`friends[name].direct` / `device.direct` 可覆盖 |
| `friends` | `Record<string, FriendConfig>` | — | 出站好友配置 |
| `device` | `DeviceConfig` | — | 入站服务配置 |

### `FriendConfig`

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `whipURLs` / `whipURL` | `string[]` / `string` | — | 必填，salt-linker 好友侧 whip URL，按顺序故障转移 |
| `peerPublic` | `string` | — | 必填，好友公钥（hex） |
| `identity` | `{private, public}` | 节点 `identity` | 可选，覆盖该好友使用的身份 |
| `psk` | `string` | — | 关系 PSK（32 字节 hex），用于 Noise IKpsk2 |
| `pairingCode` | `string` | — | 首次配对码；传入 `psk` 时不校验 |
| `direct` | `DirectConfig` | 节点 `direct` | 直连策略与重试 |
| `offerer` | `boolean` | `true` | 访问方是否发起 WebRTC offer；服务方始终为 `false` |
| `handshakeTimeout` | `number` | `10000` | 握手超时（毫秒） |
| `reconnectMin` / `reconnectMax` | `number` | Manager 默认 1s / 30s | 重连退避（毫秒） |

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

`device` 放在 `WellNet.create` 配置里，使用节点级 `identity`；`accept` 阶段按 `peers` 表用公钥识别好友并校验 `psk` 或 `pairingCode`（支持多个入站好友）。

```js
const node = await WellNet.create({
  identity: { private: "<hex>", public: "<hex>" },
  direct: { policy: "auto" },
  device: {
    linkURLs: ["wss://linker.example/api/salt/link/ep1/token"],
    peers: {
      bob: { public: "<hex>", psk: "<32-byte hex>" },
      carol: { public: "<hex>", pairingCode: "123456" },
    },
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
| `peers` | `Record<string, PeerConfig>` | — | 必填，入站好友表（至少一项） |
| `peers[name].public` | `string` | — | 必填，该好友公钥（hex） |
| `peers[name].psk` | `string` | — | 关系 PSK（32 字节 hex） |
| `peers[name].pairingCode` | `string` | — | 首次配对码；与 `psk` 至少提供一个 |
| `services` | `Record<string, Function \| string>` | — | 必填；值为 JS handler 或上游 URL 字符串 |
| `transportMode` | `string \| number` | `relay+direct` | `"relay"` / `"direct"` / `"relay+direct"`（也接受 `both`、`auto` 或位掩码） |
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

`WellNet.create` 内部组合 `gateway.Node`（双向）+ `relay.Manager`（friends）+ `relay.ServeDevice` / `tunnel.Accept` / `gateway.Node.ServeSession`（device）+ `relay.RunDirect`。

## 配对与 PSK 说明

- 首次配对：配置 `pairingCode`，Noise IK 握手会校验该配对码。
- 已配对：配置 32 字节 hex 的 `psk`，后续握手使用 Noise IKpsk2，不再校验 `pairingCode`。
- `friends[name]`/`device.peers[name]` 的 `psk` 优先于 `pairingCode`。
- 当前 JS SDK **不会自动交换/持久化 PSK**；首次配对后如需升级为 PSK 认证，需要上层按现有 Go 流程处理（`Session.SendPSK` / `RecvPSK`）后再把 `psk` 配置到下一次连接。
- 服务方按已认证的会话身份接受好友请求（`peers` 按公钥匹配）；URL 里的 `<friend>` 标签仅用于访问方路由，服务方不以此做授权。

## 限制

- `node.fetch()` 响应体当前是缓冲后构造的 `Response`，不支持流式读取（SSE / 边下边用）。
- 浏览器中不能直接访问裸 `http://<service>.<friend>.well.localhost`（也无法监听本地端口）；请在页面/Worker 代码里调用 `node.fetch()`。
- 浏览器内 JS 上游 URL 受 CORS 约束；需要无 CORS 转发时用 JS handler 自行 `fetch`，或在 Node 中使用上游 URL。
- 浏览器里 `device` 不能接收真实端口监听，但可以通过 salt-linker link WS 暴露服务；Node 同样走 WS 中继（无 `RTCPeerConnection`）。
- 一个节点只有一个节点级 `identity`；入站 `device` 使用它，出站 `friends` 可单独覆盖。

## 验证

```sh
go test ./browser/... -run 'TestSDK(Browser|Node)FetchAndListen'
```

- `TestSDKBrowserFetchAndListen`：Playwright 浏览器中 `WellNet.create` + `node.fetch()` 访问 Go 节点，以及浏览器 `create({device})` 暴露 JS handler 服务。
- `TestSDKNodeFetchAndListen`：Node 加载 wasm，验证同一节点同时 `friends` + `device` 时的 `node.fetch()`、JS handler 与上游 URL 转发。
