# AGENTS.md

## 入口（开工前先读）
- 需求与验收标准：`SPEC.md`
- 任务清单与执行顺序：`TASKS.md`（从第一个未完成的 `[ ]` 开始）
- 架构与取舍：`docs/design.md`
- 当前进度：以 `TASKS.md` 的复选框为准
- 找不到这些文件，或发现冲突 → 先停下来问；不要自行改验收标准。

## 项目
- 一句话说明：好友间 P2P 网络传输层。WebRTC DataChannel 直连优先，失败经 salt-linker 的 WS 中继回退；WS 中继同时作为信令通道（text=加密控制信令，binary=数据）；KCP 层实现从 WS 数据通道到 WebRTC DataChannel 的无缝切换。支持浏览器端（wasm）连接，并在隧道上提供 `<service>.<friend>.we.localhost` HTTP 服务访问 SDK（Go + JS）。
- 技术栈：Golang 1.27（本期无 web 界面，浏览器端以 wasm + Playwright 验证连接）

## 命令（必须使用这些，不要自创）
| 用途 | 命令 |
|---|---|
| 安装浏览器测试依赖 | `npm -C browser/e2e install` |
| 跑单个测试 | `go test ./<pkg>/...` |
| 跑全部测试 | `go test ./...` |
| Lint / 格式化 | `gofmt -l . && go vet ./...` |
| 构建 | `go build ./...` |
| wasm 编译检查 | `GOOS=js GOARCH=wasm go build ./...` |
| 构建 JS SDK wasm | `GOOS=js GOARCH=wasm go build -o sdk/js/welocal.wasm ./sdk/cmd/welocal-wasm`（产物不提交；同目录另需 Go 自带 `wasm_exec.js`） |
| 全量检查（提交前跑这个） | `go test ./... && go build ./... && GOOS=js GOARCH=wasm go build ./... && go vet ./...` |

## 目录
- `carrier/`：传输载体抽象（帧级）+ 内存 / WS / DataChannel 实现
- `tunnel/`：会话核心 —— Noise IK 握手、record 加密、KCP、smux、无缝切换
- `relay/`：salt-linker 设备侧与好友侧接入、WebRTC 信令（阶段 2）
- `gateway/`：HTTP-over-tunnel 封装（逻辑主机 `<service>.<friend>.<domain>` 或 `<friend>.<domain>` 隐式 `@`、`Client` / `Host`、smux stream 上的 HTTP/1.1）；当前仅 JS SDK 的 `fetch` / `device.services` 使用，原生上层（`we`）基于 `OpenStream`/`Listen` 自建 HTTP
- `sdk/`：可复用 Go 节点包（`Config` interface 仅作初始配置：`Profiles`/`DefaultProfile`/`Peers`/`Device` + `sdk.NewNode`，原生可 import，供 PocketBase 等实现配置；之后通过 `AddPeer`/`UpdatePeer`/`RemovePeer`、`SetProfiles`、`SetDeviceOptions`、`AddLinkURL`/`RemoveLinkURL`/`SetLinkURLs`、`OpenStream`/`Listen` 命令式操作，无 reconcile/轮询；不内置 services/HTTP/Do/Fetch）+ JS SDK（`sdk/cmd/welocal-wasm` wasm 入口，统一 `create`/`node.fetch`/`node.close`，`config_js.go` 解析后实现 `sdk.Config`；`sdk/js/index.js` ESM 封装，`create()` 自动加载同目录 `welocal.wasm`/`wasm_exec.js` 并为每次 create 启动独立 wasm 实例；用法见 `sdk/js/README.md`）
- `browser/`：wasm 端到端入口 + Playwright/Node 端到端（阶段 2/4）
- `docs/design.md`：架构与协议设计
- 不要改：`go.sum`（由 go 命令维护，不手改）

## 项目特有约定
- 纯 Go 核心（`carrier/`、`tunnel/`）不得依赖网络 / PocketBase / 文件系统，保证 `GOOS=js GOARCH=wasm` 可编译、便于单测。
- 会话加密沿用 Noise IK（X25519 + ChaChaPoly + BLAKE2s）；信令加密后走 ws text 帧。
- 浏览器/Node 端：WS 载体用 `github.com/shynome/websocket`（coder/websocket 的 fork，浏览器中可用；不要再引入 coder/websocket）；WebRTC 直连与原生共用 `relay/` 的 pion/webrtc/v4 路径（pion 自带 js/wasm 实现），策略/重试/重连复用 `relay.RunDirect` / `relay.Manager`，不要在 `browser/` 或 `sdk/` 另写一套直连实现。
- 设备侧 link URL：原生构建支持 salt-linker `ws(s)://.../api/salt/link/{ep}/{token}` 与反向 SSH `ssh://user:pass@sshd.host:22/80/127.0.0.1`（路径段为远端监听端口/地址）；wasm（浏览器/Node）不支持 SSH，`config_js.go` 解析时忽略 `ssh://` 并 `console.warn`。
- JS SDK：Go 核心编 wasm + `syscall/js`，不重写协议；统一 `create(config)` 返回 `node`（每次 create 独立 wasm 实例，Go `main` 启动即解析配置并通过 Promise 返回 node；配置解析独立放 `sdk/cmd/welocal-wasm/config_js.go`）：顶层 `profiles` 定义命名传输策略（`direct` 直连配置，握手宣告的传输能力由 `direct.policy` 推导）、`defaultProfile` 指定默认 profile；`peers` 单表按关系配独立密钥（`identity`/`peerPublic`/`psk|pairingCode`，可选 `whipURLs` 出站、`profile` 引用），`device` 配置节点级 `linkURLs`/`services` 入站暴露服务（`services[name]` 支持 JS handler `(Request)=>Response|Promise<Response>` 与上游 URL 字符串，JS fetch 转发），`node.fetch(url, init?)` 出站、`node.close()` 返回 Promise。逻辑主机默认 `<service>.<friend>.we.localhost` 或 `<friend>.we.localhost`（隐式 `@`）。
- Go gateway 也统一为 `gateway.Node`（`NewNode(NodeConfig{Friends, Services, Upstreams})`，`Do`/`Fetch`/`ProxyHandler`/`ServeSession`/`Close`），不单独暴露 Client/Host。
- 浏览器端到端测试：`browser/e2e_test.go`（中继→直连切换→断线重连）与 `browser/sdk_e2e_test.go`（`create` + `node.fetch()` + `device` 暴露服务）编译 wasm 并用 Playwright（`browser/e2e/run.mjs`）在 Chromium 中运行；`browser/sdk_node_e2e_test.go` 用 Node 加载同一 wasm 验证 Node 端；需先 `npm -C browser/e2e install`。
- 错误处理：返回带上下文的 error；包间用哨兵错误。

## 坑与备注
- npm publish 成功后 `npm view` / registry 可能延迟一段时间才显示新版本，发布后不要立刻反复轮询等待；以 `npm publish` 成功输出（如 `+ @remoon.net/we-local@0.5.0`）为准，版本最终会同步。
- 发布 JS SDK 前先重新构建 `sdk/js/welocal.wasm` 并同步 `wasm_exec.js`（两者被 `.gitignore` 忽略，但会进 npm 包；旧产物不会自动更新）。
- 浏览器 WebSocket 子协议必须是合法 token，不能含 `/`；whip 子协议定为 `welocal-v1`。
- Go wasm 的 main 返回值即结束程序；e2e 里不要在 main 末尾用 `select {}` 常驻（会冻结页面事件循环），结果写全局变量后直接返回。需要常驻的 wasm SDK（`sdk/cmd/welocal-wasm`）必须保留一个 pending timer（如 keepalive goroutine `time.Sleep(time.Hour)`）避免 wasm 单线程 deadlock 检查，再 `select {}`。
- Go wasm 里 `websocket.Conn.CloseNow` 会做 close 握手并等待对端事件；`carrier/ws_close_js.go` 用后台 goroutine 执行它，避免阻塞会话 teardown。
- wasm 协作调度下，`Session.closeWithErr` 在 `mux.Close()` 前先给 control stream / 活跃 stream 设过期 deadline 并等待 control 读循环退出；`relay/device.go` 关闭设备 link 的 yamux session 前也必须先给活跃/被 hijack 的 HTTP 流设过期 deadline，否则浏览器 host 的 `node.close()` 会冻住页面。
- 隧道 mux 是 `xtaci/smux`（smux 自带 keepalive 被禁用，tunnel 在 control stream 上用内部 ping/pong 实现 `KeepAliveInterval` / `KeepAliveTimeout`，避免两端配置不一致导致误超时）；`relay/device.go` 与 salt-linker 的设备 link 协议仍是 yamux，不要混改。
- `smux.Stream` 支持 `CloseWrite()`；`trackedStream` 和 `sdk.remoteAddrConn` 都会透传，新增 stream 包装层时记得保留半关闭能力。
- 浏览器 WebRTC 直连测试用本地 Chromium 并加 `--disable-features=WebRtcHideLocalIpsWithMdns`、`--no-sandbox`、`--disable-dev-shm-usage`。
- 调试浏览器 wasm 卡死：`go test ./browser/...` 每次会重编 wasm 并新起 Playwright Chromium（默认 `--remote-debugging-pipe`）；不要靠加 `fmt.Println`/反复重启猜时序（打印会改变调度掩盖问题），应通过 CDP `Debugger.pause` 抓 wasm callFrames 定位（本次即由此发现 mux `Stream.Read` 自旋）。
- tunnel 控制消息接收必须非阻塞（当前用无界队列 + signal）：relay 读循环同时喂 KCP binary 帧与控制消息，若控制队列满而阻塞会卡住 smux SYN/数据，表现为建链控制流超时。
- 真实 salt-linker 集成测试（`relay/saltlinker_test.go`）直接执行 `../salt-linker/salt-linker`（可用 `SALT_LINKER_BIN` 覆盖）；改 salt-linker 接入后跑 `go test ./relay/...`。
- `auto` 直连成功但无上层流量时，`CloseRelay` 会等对端首个直连 KCP 包（最多 5s verify 窗口）；测试若要验证中继关闭，先通过流发一次数据。
- Node 端 WebRTC 直连需调用方自行预注入 `window`/`RTCPeerConnection` 等全局（如 `wrtc`）；`sdk/js/index.js` 不自动 polyfill，无 WebRTC 时不做隐式回退，`config_js.go` 对非 `relay_only` 的 profile 直接报错（`TestSDKNodeRejectsDirectWithoutWrtc` 验证）；`TestSDKNodeDirect` 用脚本自行预 polyfill，找不到 `wrtc`（`NODE_PATH` 或 `sdk/js/node_modules`）时会 skip。
